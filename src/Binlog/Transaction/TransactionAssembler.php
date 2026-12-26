<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Transaction;

use EasySwoole\MysqlCdc\Binlog\Data\Gtid;
use EasySwoole\MysqlCdc\Binlog\Data\RowsQuery;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\QueryKind;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Event as ChangeEvent;
use EasySwoole\MysqlCdc\EventType as ChangeType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\Table;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;
use EasySwoole\MysqlCdc\TransactionMetadata;
use EasySwoole\MysqlCdc\TransactionStatus;

/** @internal 每条复制流独占。只保留当前事务，不在语句结束或心跳时交付。 */
final class TransactionAssembler
{
    private ?int $start = null;
    private ?string $gtid = null;
    private ?Gtid $group = null;
    private readonly TransactionBoundary $boundary;
    /** @var list<ChangeEvent> 与 changes 共享同一批 DDL 对象。 */
    private array $ddlEvents = [];
    private ?array $schemaMetadata = null;
    private readonly EventBuffer $changes;
    private int $eventCount = 0;

    public function __construct(
        private readonly string $serverUuid, private readonly ?TransactionLimits $limits,
        BufferOptions $buffer, private readonly bool $collectOrdinaryRows,
    ) {
        $this->changes = new EventBuffer($buffer);
        $this->boundary = new TransactionBoundary();
    }

    /** 跳转仍按原规则验证每行和计数。只有 XA 可能需要保留准备段。 */
    public function collectRow(string $file): bool
    {
        $this->countEvent($file);
        return $this->collectOrdinaryRows || $this->boundary->inXa();
    }

    private function countEvent(string $file): void
    {
        ++$this->eventCount;
        $this->limits?->checkEvents($file, $this->start, $this->gtid, $this->eventCount);
    }

    /** 组头先由边界检查声明长度。其他物理事件必须在行解码或载荷展开前检查。 */
    public function checkPhysical(Event $event, string $file): void
    {
        if ($event->type->isHeartbeat() || $event->type->isGroupHeader()) {
            return;
        }
        if ($this->start !== null || $event->type === EventType::QUERY) {
            $this->limits?->checkBytes($file, $this->start ?? $event->startPosition(), $this->gtid, $event->nextPosition);
        }
    }

    public function add(
        Event $event, TableMap $map, Table $table, ?array $before, ?array $after, ?RowsQuery $source,
        array $beforeMembers, array $afterMembers,
    ): void {
        $type = match ($event->type) {
            EventType::WRITE_ROWS => ChangeType::INSERT,
            EventType::UPDATE_ROWS, EventType::PARTIAL_UPDATE_ROWS => ChangeType::UPDATE,
            EventType::DELETE_ROWS => ChangeType::DELETE,
        };
        $this->changes->append(ChangeEvent::dml($type, $map->database, $map->table, $table,
            $before, $after, $event->timestamp, $source, $beforeMembers, $afterMembers));
    }

    public function accept(
        Event $event, string $file, ChangeEvent|QueryKind|XaCommand|null $query = null,
        ?array $schemaMetadata = null,
    ): ?Transaction {
        $end = $this->boundary->accept($event, $file, $query);
        if ($event->type->isGroupHeader()) {
            $this->start = self::position($event);
            $this->group = $event->data;
            $this->gtid = $event->type->isNamedGtid() ? $this->group->identifier() : null;
            $declaredEnd = $this->boundary->declaredEnd();
            $this->limits?->checkBytes($file, $this->start, $this->gtid,
                $declaredEnd ?? $event->nextPosition, declared: $declaredEnd !== null);
        } elseif ($event->type === EventType::QUERY) {
            $this->start ??= self::position($event);
            if ($schemaMetadata !== null) {
                $this->schemaMetadata = $schemaMetadata;
            }
            if ($query instanceof ChangeEvent) {
                $this->countEvent($file);
                $this->changes->append($query);
                $this->ddlEvents[] = $query;
            }
        }
        if ($end === null) {
            return null;
        }
        $xid = match ($event->type) {
            EventType::XID => $event->data->xid,
            EventType::QUERY => $query instanceof ChangeEvent || $query === QueryKind::FILTERED
                || $query === QueryKind::IGNORED || $query === QueryKind::VIEW_NAMES ? $event->data->ddlXid : null,
            default => null,
        };
        $xaId = $end instanceof XaPhase ? ($query instanceof XaCommand ? $query->xaId : $event->data->xaId) : null;
        return $this->complete($event, $file, $xid, $end, $xaId);
    }

    private static function position(Event $event): int
    {
        $start = $event->startPosition();
        if ($start < 4) {
            throw new BinlogException('无效的事务起始位置');
        }
        return $start;
    }

    private function complete(
        Event $end, string $file, int|string|null $xid, TransactionStatus|XaPhase $result, ?string $xaId,
    ): Transaction {
        if ($end->nextPosition <= $this->start) {
            throw new BinlogException('无效的事务结束位置');
        }
        $metadata = new TransactionMetadata($this->gtid, $xid, $end->serverId, $this->serverUuid,
            $file, $this->start, $end->nextPosition, $end->timestamp,
            originalCommitTimestamp: $this->group?->originalCommitTimestamp,
            immediateCommitTimestamp: $this->group?->immediateCommitTimestamp,
            lastCommitted: $this->group?->lastCommitted, sequenceNumber: $this->group?->sequenceNumber);
        $transaction = new Transaction($metadata, $this->changes->finish(), $this->ddlEvents,
            $result instanceof XaPhase ? $result : null, $xaId,
            status: $result instanceof TransactionStatus ? $result : TransactionStatus::COMMITTED,
            schemaMetadata: $this->schemaMetadata);
        $this->schemaMetadata = null;
        $this->group = null;
        $this->start = $this->gtid = null;
        $this->eventCount = 0;
        $this->ddlEvents = [];
        return $transaction;
    }

    public function finish(): void
    {
        $this->boundary->finish();
    }
}
