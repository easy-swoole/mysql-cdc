<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Storage\BufferOptions;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;

/** @internal 一次串行订阅。顺序交付完成后，交由 CheckpointTracker 决定何时提交。 */
final class SubscriptionSession
{
    private bool $stopping = false;

    public readonly BinlogHistory $history;

    public function __construct(
        private readonly bool $allowPartialRowImages = false,
        private readonly bool $checkCascades = false,
        private readonly int $batchSize = 1,
        private readonly int $intervalMs = 1000,
        private readonly ?SubscriptionMonitor $monitor = null,
        private readonly ?TransactionLimits $limits = null,
        private readonly array $tables = [],
        private readonly array $excludeTables = [],
        private readonly BufferOptions $buffer = new BufferOptions(),
    ) {
        $this->history = new BinlogHistory();
    }

    public static function fromConfig(Config $config, ?SubscriptionMonitor $monitor = null): self
    {
        return new self($config->isAllowPartialRowImages(), $config->isCheckCascadingForeignKeys(),
            $config->getCheckpointBatchSize(), $config->getCheckpointInterval(), $monitor,
            TransactionLimits::fromConfig($config), $config->getTables(), $config->getExcludeTables(),
            new BufferOptions($config->getTransactionBufferBytes(), $config->getTempDir()));
    }

    public function isStopping(): bool
    {
        return $this->stopping;
    }

    public function stop(): void
    {
        $this->stopping = true;
    }

    /**
     * @param iterable<Event> $events
     * @return CheckpointTracker 最后完整事务的进度，供跳转发布使用
     */
    public function run(
        Checkpoint|StartupSnapshot $checkpoint, iterable $events, CheckpointStore $store, ?callable $callback, ?callable $onMissingXa = null,
        ?Checkpoint $durable = null, ?array $address = null,
    ): CheckpointTracker {
        $snapshot = StartupSnapshot::from($checkpoint);
        $checkpoint = $snapshot->checkpoint;
        $tracker = new CheckpointTracker($checkpoint, $store, $this->batchSize, $this->intervalMs, $durable, $address);
        if ($this->stopping) {
            return $tracker;
        }
        if ($this->monitor !== null) {
            $this->monitor->tracker = $tracker;
        }
        $history = $this->history;
        $stream = $history->track($checkpoint, $events);
        $decoder = new SchemaDecoder($snapshot, $this->checkCascades, $this->tables, $this->excludeTables);
        $items = $decoder->stream($stream, $this->allowPartialRowImages, $this->limits, $this->buffer, $store->isStaging());
        foreach ($items as $item) {
            if ($this->stopping) {
                break;
            }
            $id = $tracker->progress?->observe($item);
            if ($history->file !== $tracker->file()) {
                if ($history->headerEnd === null) {
                    // 尚未确认新文件头，只能刷新已冻结的旧文件边界。
                    $tracker->flushIfDue();
                    continue;
                }
                $tracker->rotate($history->file, $history->headerEnd);
                // 没有 PREVIOUS_GTIDS 时，仍须处理紧随格式描述的第一笔事务。
            }
            if (!$item instanceof Transaction) {
                $tracker->flushIfDue();
                continue;
            }
            if ($this->monitor !== null) {
                $this->monitor->status = SubscriptionStatus::PROCESSING;
            }
            $delivered = $this->deliver($item, $store, $callback, $onMissingXa);
            $tracker->record($delivered ?? $item, $delivered === null, $id);
            if ($this->monitor !== null) {
                $this->monitor->transactionTime = time();
                $this->monitor->status = SubscriptionStatus::SUBSCRIBING;
            }
            unset($delivered, $item);
            if ($this->stopping) {
                break;
            }
        }
        // 仅正常结束或停止时刷新。异常必须保留原断点，不能在 finally 中补写。
        $tracker->flush();
        return $tracker;
    }

    private function deliver(
        Transaction $tx, CheckpointStore $store, ?callable $callback, ?callable $onMissingXa,
    ): ?Transaction {
        if ($tx->xaPhase?->usesPreparedBranch()) {
            try {
                $tx = $store->restoreXa($tx, $this->limits, $this->buffer);
            } catch (CheckpointException $error) {
                if ($error->reason !== CheckpointError::XA_NOT_FOUND || $onMissingXa === null || $onMissingXa($tx) !== true) {
                    throw $error;
                }
                // 仅明确放弃的缺失结束段不执行 forget。有效的零行准备段仍必须删除。
                return null;
            }
            // 准备段可能在允许部分镜像时写入，恢复时以当前配置为准。
            if (!$this->allowPartialRowImages) {
                foreach ($tx->getEvents() as $event) {
                    if ($event->hasPartialImage()) {
                        throw new BinlogException("{$tx->getBinlogFile()}:{$tx->getEndPosition()} "
                            . "{$event->getDatabase()}.{$event->getTable()} 行镜像不完整");
                    }
                }
            }
        }
        if ($callback !== null && $tx->xaPhase !== XaPhase::PREPARE && $tx->hasEvents()) {
            $callback($tx);
        }
        return $tx;
    }
}
