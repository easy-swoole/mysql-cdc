<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 当前实例的只读快照。本地活动时间为 Unix 秒，提交时间和耗时为微秒。 */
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
        private readonly ?int $lastSourceTimestamp = null,
        private readonly ?int $lastCommitTimestamp = null,
        private readonly ?int $lastTransactionLag = null,
        private readonly int $receivedEvents = 0,
        private readonly int $receivedBytes = 0,
        private readonly int $processedTransactions = 0,
        private readonly int $deliveredTransactions = 0,
        private readonly int $deliveredRows = 0,
        private readonly ?int $callbackDuration = null,
        private readonly ?int $checkpointDuration = null,
        private readonly int $spilledTransactions = 0,
        private readonly ?array $connectingAddress = null,
        private readonly ?SourceInfo $activeSource = null,
        private readonly ?SourceInfo $durableSource = null,
        private readonly int $activeSourceChanges = 0,
        private readonly int $durableSourceChanges = 0,
    ) {
    }

    public function getStatus(): SubscriptionStatus
    {
        return $this->status;
    }

    /** @return null|array{host:string,port:int} 本轮选址后到常驻复制流首个有效响应前的地址。 */
    public function getConnectingAddress(): ?array
    {
        return $this->connectingAddress;
    }

    /** 当前复制流的实际来源，包含仅有心跳的换源候选。 */
    public function getActiveSource(): ?SourceInfo
    {
        return $this->activeSource;
    }

    /** 最近确认的 GTID 断点来源。文件模式未保存历史地址。 */
    public function getDurableSource(): ?SourceInfo
    {
        return $this->durableSource;
    }

    /** 本次订阅内指定类型的 UUID 变化次数，跨重连累计。 */
    public function getSourceChangeCount(SourceChangeType $type): int
    {
        return match ($type) {
            SourceChangeType::ACTIVE => $this->activeSourceChanges,
            SourceChangeType::DURABLE => $this->durableSourceChanges,
        };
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

    /** 最近完成组的结束事件时间，Unix 秒。 */
    public function getLastSourceTimestamp(): ?int
    {
        return $this->lastSourceTimestamp;
    }

    /** 最近完成组的原始提交时间，Unix 微秒。 */
    public function getLastCommitTimestamp(): ?int
    {
        return $this->lastCommitTimestamp;
    }

    /** 本地处理完成时间减原始提交时间，微秒。心跳不会改变采样。 */
    public function getLastTransactionLag(): ?int
    {
        return $this->lastTransactionLag;
    }

    /** 实际接收的物理事件数，含重放。 */
    public function getReceivedEvents(): int
    {
        return $this->receivedEvents;
    }

    /** 原始 Binlog 字节，不含心跳和网络封装。 */
    public function getReceivedBytes(): int
    {
        return $this->receivedBytes;
    }

    /** 已处理物理组数，包括空组和 XA 的各个阶段。 */
    public function getProcessedTransactions(): int
    {
        return $this->processedTransactions;
    }

    /** 成功返回的业务回调次数。 */
    public function getDeliveredTransactions(): int
    {
        return $this->deliveredTransactions;
    }

    /** 回调交付的 DML 行数。 */
    public function getDeliveredRows(): int
    {
        return $this->deliveredRows;
    }

    /** 最近一次成功业务回调耗时，微秒。 */
    public function getCallbackDuration(): ?int
    {
        return $this->callbackDuration;
    }

    /** 最近一次成功提交订阅位点的耗时，微秒。 */
    public function getCheckpointDuration(): ?int
    {
        return $this->checkpointDuration;
    }

    /** 处理完成时使用事件文件的物理组数。 */
    public function getSpilledTransactions(): int
    {
        return $this->spilledTransactions;
    }
}
