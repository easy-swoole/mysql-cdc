<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\SeekTarget;
use EasySwoole\MysqlCdc\Binlog\TableFilter;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;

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
        private readonly TableFilter $filter = new TableFilter(),
        private readonly BufferOptions $buffer = new BufferOptions(),
        private readonly ConsumptionMode $mode = ConsumptionMode::SUBSCRIBE,
    ) {
        $this->history = new BinlogHistory();
    }

    public static function fromConfig(
        Config $config, ?SubscriptionMonitor $monitor = null, ConsumptionMode $mode = ConsumptionMode::SUBSCRIBE,
    ): self {
        return new self($config->isAllowPartialRowImages(), $config->isCheckCascadingForeignKeys(),
            $config->getCheckpointBatchSize(), $config->getCheckpointInterval(), $monitor,
            TransactionLimits::fromConfig($config), TableFilter::fromConfig($config),
            new BufferOptions($config->getTransactionBufferBytes(), $config->getTempDir()), $mode);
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
        ?Checkpoint $durable = null, ?array $address = null, ?SeekTarget $target = null,
    ): CheckpointTracker {
        $snapshot = StartupSnapshot::from($checkpoint);
        $checkpoint = $snapshot->checkpoint;
        $tracker = new CheckpointTracker($snapshot, $store, $this->batchSize, $this->intervalMs, $this->mode, $durable, $address);
        if ($this->stopping) {
            return $tracker;
        }
        $this->monitor?->track($tracker);
        $history = $this->history;
        $stream = $target === null
            ? $history->track($checkpoint, $events)
            : $target->before($history->byFile($checkpoint, $events));
        $decoder = new SchemaDecoder($snapshot, $this->checkCascades, $this->filter);
        $items = $decoder->stream($stream, $this->allowPartialRowImages, $this->limits, $this->buffer,
            collectOrdinaryRows: $this->mode === ConsumptionMode::SUBSCRIBE);
        foreach ($items as $item) {
            if ($this->stopping) {
                break;
            }
            $tracker->observe($item);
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
            $this->monitor?->processing();
            $delivered = $this->deliver($item, $store, $callback, $onMissingXa);
            $tracker->record($delivered ?? $item, $delivered === null);
            $this->monitor?->processed($delivered ?? $item, (int) round(microtime(true) * 1_000_000));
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
                $events = $this->mode === ConsumptionMode::SUBSCRIBE ? new EventBuffer($this->buffer) : null;
                $tx = $store->restoreXa($tx, $events, $this->limits, $this->allowPartialRowImages);
            } catch (CheckpointException $error) {
                if ($error->reason !== CheckpointError::XA_NOT_FOUND || $onMissingXa === null || $onMissingXa($tx) !== true) {
                    throw $error;
                }
                // 仅明确放弃的缺失结束段不执行 forget。有效的零行准备段仍必须删除。
                return null;
            }
        }
        if ($this->mode === ConsumptionMode::SUBSCRIBE && $callback !== null
            && $tx->xaPhase !== XaPhase::PREPARE && $tx->hasEvents()) {
            $started = hrtime(true);
            $callback($tx);
            $this->monitor?->delivered($tx, intdiv(hrtime(true) - $started, 1000));
        }
        return $tx;
    }
}
