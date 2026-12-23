<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\SubscriptionState;
use EasySwoole\MysqlCdc\SubscriptionStatus;

/** @internal 订阅内共享。重连保留本地活动时间和计数，断开时释放本轮跟踪器。 */
final class SubscriptionMonitor
{
    private SubscriptionStatus $status = SubscriptionStatus::INITIALIZING;
    private ?int $heartbeatTime = null;
    private ?int $eventTime = null;
    private ?int $transactionTime = null;
    private int $reconnects = 0;
    private int $attempts = 0;
    private ?CheckpointTracker $tracker = null;
    private ?BinlogPosition $durable = null;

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

    public function processed(): void
    {
        $this->transactionTime = time();
        $this->subscribing();
    }

    public function failedAttempt(): int
    {
        return ++$this->attempts;
    }

    public function received(bool $heartbeat): void
    {
        if ($heartbeat) {
            $this->heartbeatTime = time();
        } else {
            $this->eventTime = time();
        }
        $this->attempts = 0;
    }

    public function retrying(): void
    {
        ++$this->reconnects;
        $this->status = SubscriptionStatus::INITIALIZING;
    }

    public function disconnected(): void
    {
        $this->status = SubscriptionStatus::RECONNECTING;
        $this->durable = $this->tracker?->durablePosition() ?? $this->durable;
        $this->tracker = null;
    }

    public function snapshot(bool $stopping = false): SubscriptionState
    {
        $durable = $this->tracker?->durablePosition() ?? $this->durable;
        return new SubscriptionState(
            $stopping ? SubscriptionStatus::STOPPING : $this->status,
            $this->heartbeatTime, $this->eventTime, $this->transactionTime,
            $this->tracker?->processedPosition() ?? $durable, $durable, $this->tracker?->pendingCount() ?? 0,
            $this->reconnects, $this->attempts,
        );
    }
}
