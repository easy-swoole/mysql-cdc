<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\SeekTarget;
use EasySwoole\MysqlCdc\Binlog\TableFilter;
use EasySwoole\MysqlCdc\Binlog\TransactionAssembler;
use EasySwoole\MysqlCdc\Binlog\TransactionPayload;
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
        ?callable $onFirstGroup = null,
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
            ? $history->verified($checkpoint, $events)
            : $target->before($history, $checkpoint, $events);
        $decoder = new SchemaDecoder($snapshot, $this->checkCascades, $this->filter);
        $assembler = new TransactionAssembler($checkpoint->serverUuid, $this->limits, $this->buffer,
            $this->mode === ConsumptionMode::SUBSCRIBE);
        $payload = new TransactionPayload($checkpoint->file, $this->limits);
        foreach ($stream as $boundary => $physical) {
            if ($this->stopping) {
                break;
            }
            $this->limits?->checkPhysical($physical, $boundary?->file ?? $tracker->file(),
                $assembler->startPosition(), $assembler->gtid());
            $tracker->observe($physical);
            if ($boundary !== null) {
                $tracker->rotate($boundary->file, $boundary->position);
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
                continue;
            }
            $this->consume($tx, $tracker, $store, $callback, $onMissingXa);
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
        Transaction $tx, CheckpointTracker $tracker, CheckpointStore $store, ?callable $callback, ?callable $onMissingXa,
    ): void {
        $tracker->observe($tx);
        $this->monitor?->processing();
        $resolved = $tx->xaPhase?->usesPreparedBranch() ? $this->restoreXa($tx, $store, $onMissingXa) : $tx;
        if ($resolved === null) {
            $tracker->skipMissingXa($tx);
        } else {
            $this->dispatch($resolved, $callback);
            $tracker->record($resolved);
        }
        $this->monitor?->processed($resolved ?? $tx, (int) round(microtime(true) * 1_000_000));
    }

    /** 只在调用方明确授权跳过缺失分支时返回 null。 */
    private function restoreXa(Transaction $tx, CheckpointStore $store, ?callable $onMissingXa): ?Transaction
    {
        try {
            $events = $this->mode === ConsumptionMode::SUBSCRIBE ? new EventBuffer($this->buffer) : null;
            return $store->restoreXa($tx, $events, $this->limits, $this->allowPartialRowImages);
        } catch (CheckpointException $error) {
            if ($error->reason === CheckpointError::XA_NOT_FOUND && $onMissingXa !== null && $onMissingXa($tx) === true) {
                return null;
            }
            throw $error;
        }
    }

    private function dispatch(Transaction $tx, ?callable $callback): void
    {
        if ($this->mode === ConsumptionMode::SUBSCRIBE && $callback !== null
            && $tx->xaPhase !== XaPhase::PREPARE && $tx->hasEvents()) {
            $started = hrtime(true);
            $callback($tx);
            $this->monitor?->delivered($tx, intdiv(hrtime(true) - $started, 1000));
        }
    }
}
