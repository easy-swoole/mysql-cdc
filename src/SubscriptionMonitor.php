<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** @internal 订阅内共享。重连保留本地活动时间和计数，断开时释放本轮跟踪器。 */
final class SubscriptionMonitor
{
    public SubscriptionStatus $status = SubscriptionStatus::INITIALIZING;
    public ?int $heartbeatTime = null;
    public ?int $eventTime = null;
    public ?int $transactionTime = null;
    public int $reconnects = 0;
    public int $attempts = 0;
    public ?CheckpointTracker $tracker = null;
    public ?BinlogPosition $durable = null;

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
