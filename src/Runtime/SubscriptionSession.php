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
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;

/** @internal 一次串行订阅。顺序交付完成后，交由 CheckpointTracker 决定何时提交。 */
final class SubscriptionSession
{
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
        private readonly ?Closure $stopping = null,
    ) {
        $this->history = new BinlogHistory();
    }

    public static function fromConfig(
        Config $config, ?SubscriptionMonitor $monitor = null, ?Closure $stopping = null,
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
            stopping: $stopping,
        );
    }

    public function isStopping(): bool
    {
        return $this->stopping !== null && ($this->stopping)();
    }

    /** @param iterable<Event> $events */
    public function subscribe(
        Checkpoint|StartupSnapshot $checkpoint, iterable $events, CheckpointStore $store,
        SubscriptionOptions $options = new SubscriptionOptions(), ?StreamStart $start = null,
        ?callable $onFirstGroup = null,
    ): CheckpointTracker {
        $snapshot = StartupSnapshot::from($checkpoint);
        $tracker = $this->begin($snapshot, $store, ConsumptionMode::SUBSCRIBE, $start);
        $stream = $this->history->verified($snapshot->checkpoint, $events);
        return $this->consumeStream($snapshot, $stream, $tracker, $options, $onFirstGroup);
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
        $options = new SubscriptionOptions(onMissingXa: $onMissingXa === null ? null : Closure::fromCallable($onMissingXa));
        return $this->consumeStream($snapshot, $stream, $tracker, $options);
    }

    /** XA 恢复与确认使用本轮同一个正式库或跳转工作库。 */
    private function begin(
        StartupSnapshot $snapshot, CheckpointStore $store, ConsumptionMode $mode, ?StreamStart $start = null,
    ): CheckpointTracker {
        $this->store = $store;
        // 换源首组完成前，读取位置属于候选节点，已确认位置仍属于原节点。
        return new CheckpointTracker($snapshot, $store, $this->batchSize, $this->intervalMs,
            $mode, $start?->snapshot->checkpoint, $start?->address);
    }

    private function consumeStream(
        StartupSnapshot $snapshot, iterable $stream, CheckpointTracker $tracker,
        SubscriptionOptions $options, ?callable $onFirstGroup = null,
    ): CheckpointTracker {
        if ($this->isStopping()) {
            return $tracker;
        }
        $this->monitor?->track($tracker);
        $checkpoint = $snapshot->checkpoint;
        $decoder = new SchemaDecoder($snapshot, $this->checkCascades, $this->filter);
        $assembler = new TransactionAssembler($checkpoint->serverUuid, $this->limits, $this->buffer,
            $tracker->mode === ConsumptionMode::SUBSCRIBE);
        $payload = new TransactionPayload($checkpoint->file, $this->limits);
        foreach ($stream as $boundary => $physical) {
            if ($this->isStopping()) {
                break;
            }
            if ($this->limits !== null) {
                $assembler->checkPhysical($physical, $boundary?->file ?? $tracker->file());
            }
            $tracker->observe($physical);
            if ($boundary !== null) {
                $this->confirmed($tracker->rotate($boundary->file, $boundary->position), $options);
                if ($this->isStopping()) {
                    break;
                }
            }
            $inner = $payload->accept($physical);
            if ($inner === null) {
                $tx = $decoder->accept($physical, $assembler, $this->allowPartialRowImages);
            } else {
                foreach ($inner as $event) {
                    if ($this->isStopping()) {
                        break 2;
                    }
                    $tx = $decoder->accept($event, $assembler, $this->allowPartialRowImages);
                    if ($tx === null && !$this->continueAfterFlush($tracker, $options)) {
                        break 2;
                    }
                }
                unset($event);
            }
            unset($physical, $inner);
            if ($this->isStopping()) {
                break;
            }
            if ($tx === null) {
                if (!$this->continueAfterFlush($tracker, $options)) {
                    break;
                }
                continue;
            }
            if (!$this->consume($tx, $tracker, $options, $onFirstGroup)) {
                break;
            }
            unset($tx);
            $onFirstGroup = null;
            if ($this->isStopping()) {
                break;
            }
        }
        if (!$this->isStopping()) {
            $assembler->finish();
        }
        // 仅正常结束或停止时刷新。异常必须保留原断点，不能在 finally 中补写。
        $this->confirmed($tracker->flush(), $options);
        return $tracker;
    }

    /** 刷新可能同步触发换源通知，必须在推进生成器之前观察停止。 */
    private function continueAfterFlush(CheckpointTracker $tracker, SubscriptionOptions $options): bool
    {
        $this->confirmed($tracker->flushIfDue(), $options);
        return !$this->isStopping();
    }

    private function confirmed(?SourceInfo $source, SubscriptionOptions $options): void
    {
        if ($source !== null) {
            $options->notify($this->monitor?->confirmed($source));
        }
    }

    /** 只有交付前取消才返回 false。回调已正常返回的组仍需登记。 */
    private function consume(
        Transaction $tx, CheckpointTracker $tracker, SubscriptionOptions $options, ?callable $onFirstGroup,
    ): bool {
        $tracker->observe($tx);
        $this->monitor?->processing();
        $resolved = $tx;
        if ($tx->xaPhase?->usesPreparedBranch()) {
            $events = $tracker->mode === ConsumptionMode::SUBSCRIBE ? new EventBuffer($this->buffer) : null;
            try {
                $resolved = $this->store->restoreXa($tx, $events, $this->limits, $this->allowPartialRowImages);
            } catch (CheckpointException $error) {
                if ($error->reason !== CheckpointError::XA_NOT_FOUND || $options->onMissingXa === null) {
                    throw $error;
                }
                if ($this->isStopping()) {
                    return false;
                }
                if (($options->onMissingXa)($tx) !== true) {
                    throw $error;
                }
                $resolved = null;
            }
        }

        if ($resolved === null) {
            $source = $tracker->skipMissingXa($tx);
        } else {
            // XA 恢复可能在写临时文件时让出协程，尚未交付就不能清理分支。
            if ($this->isStopping()) {
                return false;
            }
            $this->dispatch($resolved, $options->onTransaction);
            $source = $tracker->record($resolved);
        }
        // 首组处理成功就重置重试，即使尚未到批量提交阈值。换源通知不计入本组延迟。
        $this->monitor?->processed($resolved ?? $tx, (int) round(microtime(true) * 1_000_000));
        if ($onFirstGroup !== null) {
            $onFirstGroup();
        }
        $this->confirmed($source, $options);
        return true;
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
