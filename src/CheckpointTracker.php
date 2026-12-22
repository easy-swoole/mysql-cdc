<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Storage\CheckpointStore;

/** @internal 一次会话的完整事务边界。只保留标量，不延长行镜像的生命周期。 */
final class CheckpointTracker
{
    private const EMPTY_BATCH = 1000;
    private const EMPTY_INTERVAL_MS = 1000;

    private string $file;
    private int $durable;
    private int $processed;
    private ?int $timestamp;
    private ?string $lastGtid;
    private ?string $pendingDigest = null;
    private int $emptyCount = 0;
    private int $businessCount = 0;
    private int $deadline = 0;
    private readonly string $uuid;
    private readonly int $caseMode;

    public function __construct(
        Checkpoint $start,
        private readonly CheckpointStore $store,
        private readonly int $batchSize,
        private readonly int $intervalMs,
    ) {
        $this->uuid = $start->serverUuid;
        $this->caseMode = $start->lowerCaseTableNames;
        $this->file = $start->file;
        $this->durable = $this->processed = $start->position;
        $this->timestamp = $start->eventTimestamp;
        $this->lastGtid = $start->lastGtid;
    }

    public function file(): string
    {
        return $this->file;
    }

    public function durablePosition(): BinlogPosition
    {
        return new BinlogPosition($this->file, $this->durable);
    }

    public function processedPosition(): BinlogPosition
    {
        return new BinlogPosition($this->file, $this->processed);
    }

    public function pendingCount(): int
    {
        return $this->businessCount + $this->emptyCount;
    }

    public function lastGtid(): ?string
    {
        return $this->lastGtid;
    }

    public function timestamp(): ?int
    {
        return $this->timestamp;
    }

    /** 已完成交付或无需交付。缺失 XA 只推进位置，绝不删除准备段。 */
    public function record(Transaction $tx, string $digest, bool $missingXa = false): void
    {
        $this->timestamp = $tx->getTimestamp();
        $this->lastGtid = $tx->getGtid();
        $this->processed = $tx->getEndPosition();
        if ($missingXa) {
            $this->savePosition($this->file, $this->processed, $digest);
            return;
        }
        if ($tx->isXa() || $tx->isDdl()) {
            $this->store->advance($tx, $this->file, $this->durable, $this->caseMode, $digest);
            $this->committed($this->file, $this->processed);
            return;
        }
        // 跳转只发布验证过的目标边界，普通事务仅需保留末笔时间及标识。
        if ($this->store->isStaging()) {
            return;
        }
        $this->pendingDigest = $digest;
        $business = (bool) $tx->getEvents();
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
        if ($this->pendingDigest !== null && hrtime(true) >= $this->deadline) {
            $this->flush();
        }
    }

    public function flush(): void
    {
        if ($this->pendingDigest !== null) {
            $this->savePosition($this->file, $this->processed, $this->pendingDigest);
        }
    }

    public function rotate(string $file, int $position, string $digest): void
    {
        $this->savePosition($file, $position, $digest);
    }

    private function savePosition(string $file, int $position, string $digest): void
    {
        $this->store->advancePosition($this->uuid, $this->file, $this->durable, $file, $position,
            $this->timestamp, $digest, $this->lastGtid);
        $this->committed($file, $position);
    }

    private function committed(string $file, int $position): void
    {
        $this->file = $file;
        $this->durable = $this->processed = $position;
        $this->pendingDigest = null;
        $this->businessCount = $this->emptyCount = 0;
        $this->deadline = 0;
    }
}
