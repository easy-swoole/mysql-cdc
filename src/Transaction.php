<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\XaPhase;

/** 两阶段 XA 的 GTID 和文件位置取最终结束段。 */
final class Transaction
{
    private readonly ?TransactionStatus $status;

    /**
     * @internal
     * @param list<Event> $events
     * @param list<Event> $ddlEvents
     */
    public function __construct(
        private readonly ?string $gtid,
        private readonly int|string|null $xid,
        private readonly int $serverId,
        private readonly string $serverUuid,
        private readonly string $binlogFile,
        private readonly int $startPosition,
        private readonly int $endPosition,
        private readonly int $timestamp,
        private readonly array $events,
        private readonly array $ddlEvents,
        /** @internal */
        public readonly ?XaPhase $xaPhase = null,
        private readonly ?string $xaId = null,
        private readonly ?string $prepareGtid = null,
        TransactionStatus $status = TransactionStatus::COMMITTED,
    ) {
        $this->status = match ($xaPhase) {
            XaPhase::PREPARE => null,
            XaPhase::ROLLBACK, XaPhase::DIRECT_ROLLBACK => TransactionStatus::ROLLED_BACK,
            XaPhase::ONE_PHASE, XaPhase::COMMIT => TransactionStatus::COMMITTED,
            null => $status,
        };
    }

    public function getStatus(): TransactionStatus
    {
        return $this->status ?? throw new \LogicException('XA PREPARE 尚无最终结果');
    }

    public function isCommitted(): bool
    {
        return $this->status === TransactionStatus::COMMITTED;
    }

    public function isRolledBack(): bool
    {
        return $this->status === TransactionStatus::ROLLED_BACK;
    }

    public function getGtid(): ?string
    {
        return $this->gtid;
    }

    public function isXa(): bool
    {
        return $this->xaPhase !== null;
    }

    /** 规范化为 MySQL 日志使用的十六进制 gtrid、bqual 和十进制 formatID。 */
    public function getXaId(): ?string
    {
        return $this->xaId;
    }

    public function getPrepareGtid(): ?string
    {
        return $this->prepareGtid;
    }

    /** @internal 以已持久化的准备段补齐最终结束段的行镜像。 */
    public function withPreparedEvents(array $events, ?string $gtid): self
    {
        return new self($this->gtid, $this->xid, $this->serverId, $this->serverUuid, $this->binlogFile,
            $this->startPosition, $this->endPosition, $this->timestamp, $events, [], $this->xaPhase, $this->xaId, $gtid);
    }

    public function getXid(): int|string|null
    {
        return $this->xid;
    }

    public function getServerId(): int
    {
        return $this->serverId;
    }

    public function getServerUuid(): string
    {
        return $this->serverUuid;
    }

    public function getBinlogFile(): string
    {
        return $this->binlogFile;
    }

    public function getStartPosition(): int
    {
        return $this->startPosition;
    }

    public function getEndPosition(): int
    {
        return $this->endPosition;
    }

    public function getTimestamp(): int
    {
        return $this->timestamp;
    }

    /** @return list<Event> */
    public function getEvents(): array
    {
        return $this->events;
    }

    /** CREATE TABLE ... SELECT 可同时包含 DDL 和行变更。 */
    public function isDdl(): bool
    {
        return $this->ddlEvents !== [];
    }

    /** @internal @return list<Event> */
    public function getDdlEvents(): array
    {
        return $this->ddlEvents;
    }
}
