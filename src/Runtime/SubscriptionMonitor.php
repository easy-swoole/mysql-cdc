<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\SourceChangedEvent;
use EasySwoole\MysqlCdc\SourceChangeType;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\SubscriptionState;
use EasySwoole\MysqlCdc\SubscriptionStatus;
use EasySwoole\MysqlCdc\Transaction;

/** @internal 订阅内共享。重连保留本地活动时间和计数，断开时释放本轮跟踪器。 */
final class SubscriptionMonitor
{
    private SubscriptionStatus $status = SubscriptionStatus::INITIALIZING;
    private ?int $heartbeatTime = null;
    private ?int $eventTime = null;
    private ?int $transactionTime = null;
    private int $reconnects = 0;
    private ?CheckpointTracker $tracker = null;
    private ?BinlogPosition $durable = null;
    private ?array $connectingAddress = null;
    private ?SourceInfo $activeSource = null;
    private ?SourceInfo $durableSource = null;
    private ?SourceInfo $lastActiveSource = null;
    private int $activeSourceChanges = 0;
    private int $durableSourceChanges = 0;
    private ?int $lastSourceTimestamp = null;
    private ?int $lastCommitTimestamp = null;
    private ?int $lastTransactionLag = null;
    private int $receivedEvents = 0;
    private int $receivedBytes = 0;
    private int $processedTransactions = 0;
    private int $deliveredTransactions = 0;
    private int $deliveredRows = 0;
    private ?int $callbackDuration = null;
    private ?int $checkpointDuration = null;
    private int $spilledTransactions = 0;

    /** @param array{host:string,port:int} $address */
    public function attempting(array $address): void
    {
        $this->connectingAddress = $address;
    }

    public function streaming(SourceInfo $source): ?SourceChangedEvent
    {
        // 首次恢复以断点为基准。重连不能用较早的确认源覆盖上一个活动源。
        $previous = $this->lastActiveSource ?? $this->durableSource;
        $this->connectingAddress = null;
        $this->lastActiveSource = $this->activeSource = $source;
        if ($previous === null || $previous->serverUuid === $source->serverUuid) {
            return null;
        }
        ++$this->activeSourceChanges;
        return new SourceChangedEvent(SourceChangeType::ACTIVE, $previous, $source);
    }

    public function connecting(callable $connect): void
    {
        $this->status = SubscriptionStatus::CONNECTING;
        try {
            $connect();
        } finally {
            $this->status = SubscriptionStatus::INITIALIZING;
        }
    }

    public function restored(Checkpoint $checkpoint): void
    {
        $this->durable = new BinlogPosition($checkpoint->file, $checkpoint->position,
            $checkpoint->gtidSet !== null ? $checkpoint->serverUuid : null);
        $this->durableSource = $checkpoint->sourceAddress === null ? null
            : SourceInfo::fromAddress($checkpoint->sourceAddress, $checkpoint->serverUuid);
    }

    public function track(CheckpointTracker $tracker): void
    {
        $this->tracker = $tracker;
    }

    public function subscribing(): void
    {
        $this->status = SubscriptionStatus::SUBSCRIBING;
    }

    public function processing(): void
    {
        $this->status = SubscriptionStatus::PROCESSING;
    }

    public function delivered(Transaction $tx, int $duration): void
    {
        ++$this->deliveredTransactions;
        $this->deliveredRows += $tx->getEventCount() - count($tx->getDdlEvents());
        $this->callbackDuration = $duration;
    }

    /** 只保存采样结果，不能因监控延长事件集合或匿名文件的生命周期。 */
    public function processed(Transaction $tx, int $completedAt): void
    {
        ++$this->processedTransactions;
        if ($tx->getEvents()->isFileBacked()) {
            ++$this->spilledTransactions;
        }
        $this->transactionTime = intdiv($completedAt, 1_000_000);
        $this->lastSourceTimestamp = $tx->getTimestamp();
        $this->lastCommitTimestamp = $tx->getOriginalCommitTimestamp();
        $this->lastTransactionLag = $this->lastCommitTimestamp === null ? null : $completedAt - $this->lastCommitTimestamp;
        $this->subscribing();
    }

    public function receivedPhysical(int $bytes): void
    {
        ++$this->receivedEvents;
        $this->receivedBytes += $bytes;
        $this->eventTime = time();
    }

    public function receivedHeartbeat(): void
    {
        $this->heartbeatTime = time();
    }

    public function retrying(): void
    {
        ++$this->reconnects;
        $this->status = SubscriptionStatus::INITIALIZING;
    }

    public function disconnected(): void
    {
        $this->status = SubscriptionStatus::RECONNECTING;
        $this->connectingAddress = null;
        $this->activeSource = null;
        [$this->durableSource, $this->durableSourceChanges] = $this->confirmedSource();
        $this->durable = $this->tracker?->durablePosition() ?? $this->durable;
        $this->checkpointDuration = $this->tracker?->checkpointDuration() ?? $this->checkpointDuration;
        $this->tracker = null;
    }

    /**
     * 一轮复制只可能确认一个源。采样只读，断线释放跟踪器时才合入累计次数。
     * @return array{?SourceInfo, int}
     */
    private function confirmedSource(): array
    {
        $source = $this->tracker?->committedSource();
        if ($source === null) {
            return [$this->durableSource, $this->durableSourceChanges];
        }
        $changed = $this->durableSource !== null && $source->serverUuid !== $this->durableSource->serverUuid;
        return [$source, $this->durableSourceChanges + (int) $changed];
    }

    public function snapshot(bool $stopping = false, int $attempts = 0): SubscriptionState
    {
        $durable = $this->tracker?->durablePosition() ?? $this->durable;
        [$source, $changes] = $this->confirmedSource();
        return new SubscriptionState(
            $stopping ? SubscriptionStatus::STOPPING : $this->status,
            $this->heartbeatTime, $this->eventTime, $this->transactionTime,
            $this->tracker?->processedPosition() ?? $durable, $durable, $this->tracker?->pendingCount() ?? 0,
            $this->reconnects, $attempts,
            lastSourceTimestamp: $this->lastSourceTimestamp,
            lastCommitTimestamp: $this->lastCommitTimestamp,
            lastTransactionLag: $this->lastTransactionLag,
            receivedEvents: $this->receivedEvents,
            receivedBytes: $this->receivedBytes,
            processedTransactions: $this->processedTransactions,
            deliveredTransactions: $this->deliveredTransactions,
            deliveredRows: $this->deliveredRows,
            callbackDuration: $this->callbackDuration,
            checkpointDuration: $this->tracker?->checkpointDuration() ?? $this->checkpointDuration,
            spilledTransactions: $this->spilledTransactions,
            connectingAddress: $this->connectingAddress,
            activeSource: $this->activeSource,
            durableSource: $source,
            activeSourceChanges: $this->activeSourceChanges,
            durableSourceChanges: $changes,
        );
    }
}
