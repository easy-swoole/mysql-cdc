<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 当前实例的只读快照。时间为本地 Unix 秒，不包含业务载荷或数据库连接。 */
final class SubscriptionState
{
    public function __construct(
        private readonly SubscriptionStatus $status = SubscriptionStatus::IDLE,
        private readonly ?int $lastHeartbeatTime = null,
        private readonly ?int $lastEventTime = null,
        private readonly ?int $lastTransactionTime = null,
        private readonly ?BinlogPosition $processedPosition = null,
        private readonly ?BinlogPosition $durablePosition = null,
        private readonly int $pendingTransactionCount = 0,
        private readonly int $reconnectCount = 0,
        private readonly int $reconnectAttempts = 0,
    ) {
    }

    public function getStatus(): SubscriptionStatus
    {
        return $this->status;
    }

    public function getLastHeartbeatTime(): ?int
    {
        return $this->lastHeartbeatTime;
    }

    public function getLastEventTime(): ?int
    {
        return $this->lastEventTime;
    }

    public function getLastTransactionTime(): ?int
    {
        return $this->lastTransactionTime;
    }

    public function getProcessedPosition(): ?BinlogPosition
    {
        return $this->processedPosition;
    }

    public function getDurablePosition(): ?BinlogPosition
    {
        return $this->durablePosition;
    }

    public function getPendingTransactionCount(): int
    {
        return $this->pendingTransactionCount;
    }

    public function getReconnectCount(): int
    {
        return $this->reconnectCount;
    }

    public function getReconnectAttempts(): int
    {
        return $this->reconnectAttempts;
    }
}
