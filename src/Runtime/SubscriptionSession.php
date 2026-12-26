<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use Closure;
use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\Payload\TransactionPayload;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\SeekTarget;
use EasySwoole\MysqlCdc\Binlog\TableFilter;
use EasySwoole\MysqlCdc\Binlog\Transaction\TransactionAssembler;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\SourceChangedEvent;
use EasySwoole\MysqlCdc\SourceChangeType;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;

/** @internal 一次串行订阅。顺序交付完成后，交由 CheckpointTracker 决定何时提交。 */
final class SubscriptionSession
{
    private bool $stopping = false;
    private CheckpointStore $store;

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
    ) {
        $this->history = new BinlogHistory();
    }

    public static function fromConfig(
        Config $config, ?SubscriptionMonitor $monitor = null,
    ): self {
        return new self(
            allowPartialRowImages: $config->isAllowPartialRowImages(),
            checkCascades: $config->isCheckCascadingForeignKeys(),
            batchSize: $config->getCheckpointBatchSize(),
            intervalMs: $config->getCheckpointInterval(),
            monitor: $monitor,
            limits: TransactionLimits::fromConfig($config),
            filter: TableFilter::fromConfig($config),
            buffer: BufferOptions::fromConfig($config),
        );
    }

    public function isStopping(): bool
    {
        return $this->stopping;
    }

    public function stop(): void
    {
        $this->stopping = true;
    }

    /** @param iterable<Event> $events */
    public function subscribe(
        Checkpoint|StartupSnapshot $checkpoint, iterable $events, CheckpointStore $store,
        ?callable $callback, ?callable $onMissingXa = null, ?StreamStart $start = null, ?callable $onFirstGroup = null,
        ?Closure $onSourceChanged = null,
    ): CheckpointTracker {
        $snapshot = StartupSnapshot::from($checkpoint);
        $onFirstCommit = null;
        if ($onSourceChanged !== null && $start?->changesSource()) {
            $old = $start->snapshot->checkpoint;
            $previous = SourceInfo::fromAddress($old->sourceAddress, $old->serverUuid);
            $onFirstCommit = static function (SourceInfo $current) use ($previous, $onSourceChanged): void {
                $onSourceChanged(new SourceChangedEvent(SourceChangeType::DURABLE, $previous, $current));
            };
        }
        $tracker = $this->begin($snapshot, $store, ConsumptionMode::SUBSCRIBE, $start, $onFirstCommit);
        $stream = $this->history->verified($snapshot->checkpoint, $events);
        return $this->consumeStream($snapshot, $stream, $tracker, $onMissingXa, $callback, $onFirstGroup);
    }

    /**
     * 跳转只演进工作库。指定目标时复核目标组，已截取的前段直接检查连续性。
     * @param iterable<Event> $events
     */
    public function seek(
        Checkpoint|StartupSnapshot $checkpoint, iterable $events, CheckpointStore $stage,
        ?callable $onMissingXa = null, ?SeekTarget $target = null,
    ): CheckpointTracker {
        $snapshot = StartupSnapshot::from($checkpoint);
        $tracker = $this->begin($snapshot, $stage, ConsumptionMode::SEEK);
        $stream = $target === null
            ? $this->history->verified($snapshot->checkpoint, $events)
            : $target->before($this->history, $snapshot->checkpoint, $events);
        return $this->consumeStream($snapshot, $stream, $tracker, $onMissingXa);
    }

    /** XA 恢复与确认使用本轮同一个正式库或跳转工作库。 */
    private function begin(
        StartupSnapshot $snapshot, CheckpointStore $store, ConsumptionMode $mode, ?StreamStart $start = null,
        ?Closure $onFirstCommit = null,
    ): CheckpointTracker {
        $this->store = $store;
        // 换源首组完成前，读取位置属于候选节点，已确认位置仍属于原节点。
        return new CheckpointTracker($snapshot, $store, $this->batchSize, $this->intervalMs,
            $mode, $start?->snapshot->checkpoint, $start?->address, $onFirstCommit);
    }

    private function consumeStream(
        StartupSnapshot $snapshot, iterable $stream, CheckpointTracker $tracker,
        ?callable $onMissingXa, ?callable $callback = null, ?callable $onFirstGroup = null,
    ): CheckpointTracker {
        if ($this->stopping) {
            return $tracker;
        }
        $this->monitor?->track($tracker);
        $checkpoint = $snapshot->checkpoint;
        $decoder = new SchemaDecoder($snapshot, $this->checkCascades, $this->filter);
        $assembler = new TransactionAssembler($checkpoint->serverUuid, $this->limits, $this->buffer,
            $tracker->mode === ConsumptionMode::SUBSCRIBE);
        $payload = new TransactionPayload($checkpoint->file, $this->limits);
        foreach ($stream as $boundary => $physical) {
            if ($this->stopping) {
                break;
            }
            if ($this->limits !== null) {
                $assembler->checkPhysical($physical, $boundary?->file ?? $tracker->file());
            }
            $tracker->observe($physical);
            if ($boundary !== null) {
                $tracker->rotate($boundary->file, $boundary->position);
                if ($this->stopping) {
                    break;
                }
            }
            $inner = $payload->accept($physical);
            if ($inner === null) {
                $tx = $decoder->accept($physical, $assembler, $this->allowPartialRowImages);
            } else {
                foreach ($inner as $event) {
                    if ($this->stopping) {
                        break 2;
                    }
                    $tx = $decoder->accept($event, $assembler, $this->allowPartialRowImages);
                    if ($tx === null) {
                        $tracker->flushIfDue();
                    }
                }
                unset($event);
            }
            unset($physical, $inner);
            if ($this->stopping) {
                break;
            }
            if ($tx === null) {
                $tracker->flushIfDue();
                if ($this->stopping) {
                    break;
                }
                continue;
            }
            $this->consume($tx, $tracker, $callback, $onMissingXa);
            unset($tx);
            if ($onFirstGroup !== null) {
                $onFirstGroup();
                $onFirstGroup = null;
            }
            if ($this->stopping) {
                break;
            }
        }
        if (!$this->stopping) {
            $assembler->finish();
        }
        // 仅正常结束或停止时刷新。异常必须保留原断点，不能在 finally 中补写。
        $tracker->flush();
        return $tracker;
    }

    private function consume(
        Transaction $tx, CheckpointTracker $tracker, ?callable $callback, ?callable $onMissingXa,
    ): void {
        $tracker->observe($tx);
        $this->monitor?->processing();
        $resolved = $tx->xaPhase?->usesPreparedBranch() ? $this->restoreXa($tx, $onMissingXa, $tracker->mode) : $tx;
        if ($resolved === null) {
            $tracker->skipMissingXa($tx);
        } else {
            // 回调正常返回后即可登记本笔，批量限制仅作用于 SQLite 提交。
            $this->dispatch($resolved, $callback);
            $tracker->record($resolved);
        }
        $this->monitor?->processed($resolved ?? $tx, (int) round(microtime(true) * 1_000_000));
    }

    /** 只在调用方明确授权跳过缺失分支时返回 null。 */
    private function restoreXa(
        Transaction $tx, ?callable $onMissingXa, ConsumptionMode $mode,
    ): ?Transaction {
        try {
            $events = $mode === ConsumptionMode::SUBSCRIBE ? new EventBuffer($this->buffer) : null;
            return $this->store->restoreXa($tx, $events, $this->limits, $this->allowPartialRowImages);
        } catch (CheckpointException $error) {
            if ($error->reason === CheckpointError::XA_NOT_FOUND && $onMissingXa !== null && $onMissingXa($tx) === true) {
                return null;
            }
            throw $error;
        }
    }

    private function dispatch(Transaction $tx, ?callable $callback): void
    {
        if ($callback !== null
            && $tx->xaPhase !== XaPhase::PREPARE && $tx->hasEvents()) {
            $started = hrtime(true);
            $callback($tx);
            $this->monitor?->delivered($tx, intdiv(hrtime(true) - $started, 1000));
        }
    }
}
