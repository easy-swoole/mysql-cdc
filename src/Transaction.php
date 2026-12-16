<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 一个已到达提交边界的 binlog 事务，只包含订阅库的事件。 */
final class Transaction
{
    /** @param list<Event> $events */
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
    ) {
    }

    public function getGtid(): ?string
    {
        return $this->gtid;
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
        foreach ($this->events as $event) {
            if ($event->getType() === EventType::DDL) {
                return true;
            }
        }
        return false;
    }
}
