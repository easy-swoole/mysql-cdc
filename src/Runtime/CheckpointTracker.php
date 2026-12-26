<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use Closure;
use EasySwoole\MysqlCdc\Binlog\Event as BinlogEvent;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointProgress;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Transaction;

/** @internal 一次会话的完整事务边界。只保留标量和可选的 GTID 集合，不延长行镜像的生命周期。 */
final class CheckpointTracker
{
    private const EMPTY_BATCH = 1000;
    private const EMPTY_INTERVAL_MS = 1000;

    private string $file;
    private BinlogPosition $durable;
    private int $processed;
    private ?int $timestamp;
    private ?string $lastGtid;
    private int $emptyCount = 0;
    private int $businessCount = 0;
    private int $deadline = 0;
    private ?int $checkpointDuration = null;
    private readonly string $uuid;
    private readonly ?array $address;
    private ?SourceInfo $committedSource = null;
    private readonly ?GtidProgress $progress;
    private readonly int $caseMode;

    public function __construct(
        StartupSnapshot $snapshot,
        private readonly CheckpointStore $store,
        private readonly int $batchSize,
        private readonly int $intervalMs,
        public readonly ConsumptionMode $mode,
        ?Checkpoint $durable = null, ?array $address = null,
        private ?Closure $onFirstCommit = null,
    ) {
        $start = $snapshot->checkpoint;
        $set = $snapshot->gtidSet();
        $this->progress = $set === null ? null : new GtidProgress($set);
        $this->address = $set === null ? null : ($address ?? $start->sourceAddress);
        $this->uuid = $start->serverUuid;
        $this->durable = BinlogPosition::from($durable ?? $start);
        $this->caseMode = $start->lowerCaseTableNames;
        $this->file = $start->file;
        $this->processed = $start->position;
        $this->timestamp = $start->eventTimestamp;
        $this->lastGtid = $start->lastGtid;
    }

    public function file(): string
    {
        return $this->file;
    }

    public function durablePosition(): BinlogPosition
    {
        return $this->progress ? $this->durable : new BinlogPosition($this->durable->file, $this->durable->position);
    }

    public function processedPosition(): BinlogPosition
    {
        return new BinlogPosition($this->file, $this->processed, $this->progress ? $this->uuid : null);
    }

    /** 只表示本轮实际提交过的源，首次提交前继续使用恢复时的源。 */
    public function committedSource(): ?SourceInfo
    {
        return $this->committedSource;
    }

    /** 最近一次成功写入的耗时，含 SQLite 提交，单位微秒。 */
    public function checkpointDuration(): ?int
    {
        return $this->checkpointDuration;
    }

    public function pendingCount(): int
    {
        return $this->businessCount + $this->emptyCount;
    }

    public function observe(BinlogEvent|Transaction $item): void
    {
        $this->progress?->observe($item);
    }

    public function timestamp(): ?int
    {
        return $this->timestamp;
    }

    private function confirm(Transaction $tx): void
    {
        $this->progress?->confirm();
        $this->timestamp = $tx->getTimestamp();
        $this->lastGtid = $tx->getGtid();
        $this->processed = $tx->getEndPosition();
    }

    /** 调用方明确放弃缺失的结束段。只确认位点，绝不删除准备段。 */
    public function skipMissingXa(Transaction $tx): void
    {
        $this->confirm($tx);
        $this->savePosition($this->file, $this->processed);
    }

    /** 已完成交付或无需交付。零行 XA 也必须按完整分支处理。 */
    public function record(Transaction $tx): void
    {
        $this->confirm($tx);
        if ($tx->isXa() || $tx->isDdl()) {
            $this->savePosition($this->file, $this->processed, $tx);
            return;
        }
        // 跳转只发布验证过的目标边界，普通事务仅需保留末笔时间及标识。
        if ($this->mode === ConsumptionMode::SEEK) {
            return;
        }
        $business = $tx->hasEvents();
        $count = $business ? ++$this->businessCount : ++$this->emptyCount;
        if ($count >= ($business ? $this->batchSize : self::EMPTY_BATCH)) {
            $this->flush();
            return;
        }
        // 各自从首笔开始计时。另一类事务加入时只可提前刷新，不能推迟。
        $now = hrtime(true);
        if ($count === 1) {
            $interval = $business ? $this->intervalMs : self::EMPTY_INTERVAL_MS;
            $due = $now + $interval * 1_000_000;
            $this->deadline = min($this->deadline ?: PHP_INT_MAX, $due);
        }
        if ($now >= $this->deadline) {
            $this->flush();
        }
    }

    public function flushIfDue(): void
    {
        if ($this->pendingCount() > 0 && hrtime(true) >= $this->deadline) {
            $this->flush();
        }
    }

    public function flush(): void
    {
        if ($this->pendingCount() > 0) {
            $this->savePosition($this->file, $this->processed);
        }
    }

    public function rotate(string $file, int $position): void
    {
        $this->savePosition($file, $position);
    }

    public function freeze(string $file, int $position): CheckpointProgress
    {
        return new CheckpointProgress(new BinlogPosition($file, $position, $this->uuid),
            $this->timestamp, $this->lastGtid, $this->progress?->encode(), $this->address);
    }

    private function savePosition(string $file, int $position, ?Transaction $transaction = null): void
    {
        $next = $this->freeze($file, $position);
        $started = hrtime(true);
        $this->store->advance($this->durable, $next, $transaction, $this->caseMode);
        $this->checkpointDuration = intdiv(hrtime(true) - $started, 1000);
        $this->durable = $next->position;
        if ($this->address !== null) {
            $this->committedSource ??= SourceInfo::fromAddress($this->address, $this->uuid);
        }
        $this->file = $file;
        $this->processed = $position;
        $this->businessCount = $this->emptyCount = 0;
        $this->deadline = 0;
        // 写入已提交，内存进度与批次也已更新。通知错误不能回滚或重试本次提交。
        if ($this->onFirstCommit !== null) {
            $notify = $this->onFirstCommit;
            $this->onFirstCommit = null;
            $notify($this->committedSource);
        }
    }
}
