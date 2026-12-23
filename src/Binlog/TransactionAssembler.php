<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\Gtid;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Event as ChangeEvent;
use EasySwoole\MysqlCdc\EventType as ChangeType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\Table;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;
use EasySwoole\MysqlCdc\TransactionStatus;

/** @internal 每条复制流独占。只保留当前事务，不在语句结束或心跳时交付。 */
final class TransactionAssembler
{
    private ?int $start = null;
    private ?string $gtid = null;
    private ?Gtid $group = null;
    private bool $begun = false;
    private ?string $xaId = null;
    private bool $xaEnded = false;
    private ?string $sql = null;
    /** @var list<ChangeEvent> 与 changes 共享同一批 DDL 对象。 */
    private array $ddlEvents = [];
    private readonly EventBuffer $changes;
    private int $eventCount = 0;

    public function __construct(
        private readonly string $serverUuid, private readonly ?TransactionLimits $limits,
        BufferOptions $buffer, private readonly bool $collectOrdinaryRows,
    ) {
        $this->changes = new EventBuffer($buffer);
    }

    /** 跳转仍按原规则验证每行和计数。只有 XA 可能需要保留准备段。 */
    public function collectRow(string $file): bool
    {
        $this->countEvent($file);
        return $this->collectOrdinaryRows || $this->xaId !== null;
    }

    private function countEvent(string $file): void
    {
        ++$this->eventCount;
        $this->limits?->checkEvents($file, $this->start, $this->gtid, $this->eventCount);
    }

    /** 在应用 DDL 或展开行之前按连续物理位置检查。心跳不占日志空间。 */
    public function checkSize(Event $event, string $file): void
    {
        if ($this->limits === null || $event->type->isHeartbeat()) {
            return;
        }
        if ($this->start !== null) {
            $this->limits->checkBytes($file, $this->start, $this->gtid, $event->nextPosition);
            return;
        }
        switch ($event->type) {
            case EventType::GTID:
            case EventType::GTID_TAGGED:
                $this->limits->checkBytes($file, self::position($event), $event->data->identifier(), $event->nextPosition);
                break;
            case EventType::ANONYMOUS_GTID:
            case EventType::QUERY:
                $this->limits->checkBytes($file, self::position($event), null, $event->nextPosition);
                break;
        }
    }

    public function add(Event $event, TableMap $map, Table $table, ?array $before, ?array $after): void
    {
        $type = match ($event->type) {
            EventType::WRITE_ROWS => ChangeType::INSERT,
            EventType::UPDATE_ROWS, EventType::PARTIAL_UPDATE_ROWS => ChangeType::UPDATE,
            EventType::DELETE_ROWS => ChangeType::DELETE,
        };
        $this->changes->append(ChangeEvent::dml($type, $map->database, $map->table, $table,
            $before, $after, $event->timestamp, $this->sql));
    }

    public function query(Event $event, string $file, ChangeEvent|QueryKind|XaCommand $query): ?Transaction
    {
        $this->start ??= self::position($event);
        if ($query instanceof XaCommand) {
            return $this->xa($event, $file, $query);
        }
        if ($query === QueryKind::SAVEPOINT) {
            if (!$this->begun || $this->xaEnded) {
                throw new BinlogException('保存点操作缺少活动事务');
            }
            // ROW 日志中的行镜像已反映保存点回滚结果，保存点不结束事务。
            return null;
        }
        if ($this->xaId !== null) {
            throw new BinlogException('XA 分支中出现非 XA 控制语句');
        }
        if ($query === QueryKind::BEGIN) {
            if ($this->begun) {
                throw new BinlogException('事务重复 BEGIN');
            }
            $this->begun = true;
            return null;
        }
        if ($query === QueryKind::COMMIT || $query === QueryKind::ROLLBACK) {
            if (!$this->begun) {
                throw new BinlogException("{$query->name} 缺少 BEGIN");
            }
            if ($query === QueryKind::ROLLBACK && $this->ddlEvents) {
                throw new BinlogException('含 DDL 的事务回滚，无法继续使用临时结构');
            }
            return $this->complete($event, $file, null, status: $query === QueryKind::ROLLBACK
                ? TransactionStatus::ROLLED_BACK : TransactionStatus::COMMITTED);
        }
        if ($query instanceof ChangeEvent) {
            $this->countEvent($file);
            $this->changes->append($query);
            $this->ddlEvents[] = $query;
        }
        // 外库和已知无影响的语句不增加业务事件，仍须遵守外围事务边界。
        return $this->begun ? null : $this->complete($event, $file, $event->data->ddlXid);
    }

    public function accept(Event $event, string $file): ?Transaction
    {
        $data = $event->data;
        switch ($event->type) {
            case EventType::ROTATE:
            case EventType::FORMAT_DESCRIPTION:
            case EventType::STOP:
                $this->finish();
                break;
            case EventType::XA_PREPARE:
                if (!$this->xaEnded || $data->xaId !== $this->xaId) {
                    throw new BinlogException('XA_PREPARE 与当前分支不匹配');
                }
                return $this->complete($event, $file, null, $data->onePhase ? XaPhase::ONE_PHASE : XaPhase::PREPARE);
            case EventType::GTID_TAGGED:
            case EventType::GTID:
            case EventType::ANONYMOUS_GTID:
                $this->finish();
                $this->start = self::position($event);
                $this->group = $data;
                if ($event->type !== EventType::ANONYMOUS_GTID) {
                    $this->gtid = $data->identifier();
                }
                break;
            case EventType::ROWS_QUERY:
                $this->sql = $data->sql;
                break;
            case EventType::TABLE_MAP:
                if (!$this->begun || $this->xaEnded) {
                    throw new BinlogException('TABLE_MAP 缺少活动事务');
                }
                break;
            case EventType::WRITE_ROWS:
            case EventType::UPDATE_ROWS:
            case EventType::PARTIAL_UPDATE_ROWS:
            case EventType::DELETE_ROWS:
                if ($data->endsStatement()) {
                    $this->sql = null;
                }
                break;
            case EventType::XID:
                if (!$this->begun || $this->xaId !== null) {
                    throw new BinlogException('XID 缺少普通事务 BEGIN');
                }
                return $this->complete($event, $file, $data->xid);
        }
        return null;
    }

    private function xa(Event $event, string $file, XaCommand $command): ?Transaction
    {
        $id = $command->xaId;
        if ($command->action === 'END') {
            if ($id !== $this->xaId || $this->xaEnded) {
                throw new BinlogException('XA END 与当前分支不匹配');
            }
            $this->xaEnded = true;
            return null;
        }
        if ($this->begun) {
            if ($command->action === 'ROLLBACK' && $this->xaEnded && $id === $this->xaId) {
                return $this->complete($event, $file, null, XaPhase::DIRECT_ROLLBACK);
            }
            throw new BinlogException('当前事务尚未结束，无法开始另一段 XA');
        }
        $this->xaId = $id;
        if ($command->action === 'START') {
            $this->begun = true;
            return null;
        }
        return $this->complete($event, $file, null, $command->action === 'COMMIT' ? XaPhase::COMMIT : XaPhase::ROLLBACK);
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
        Event $end, string $file, int|string|null $xid, ?XaPhase $phase = null,
        TransactionStatus $status = TransactionStatus::COMMITTED,
    ): Transaction {
        if ($end->payloadLast === false) {
            throw new BinlogException('事务在压缩载荷内部提前结束');
        }
        if ($end->nextPosition <= $this->start) {
            throw new BinlogException('无效的事务结束位置');
        }
        $transaction = new Transaction($this->gtid, $xid, $end->serverId, $this->serverUuid,
            $file, $this->start, $end->nextPosition, $end->timestamp, $this->changes->finish(),
            $this->ddlEvents, $phase, $this->xaId, status: $status,
            originalCommitTimestamp: $this->group?->originalCommitTimestamp,
            immediateCommitTimestamp: $this->group?->immediateCommitTimestamp,
            lastCommitted: $this->group?->lastCommitted, sequenceNumber: $this->group?->sequenceNumber);
        $this->group = null;
        $this->xaId = null;
        $this->xaEnded = false;
        $this->start = $this->gtid = $this->sql = null;
        $this->begun = false;
        $this->eventCount = 0;
        $this->ddlEvents = [];
        return $transaction;
    }

    public function finish(): void
    {
        if ($this->start !== null) {
            throw new BinlogException('事务尚未结束，无法确认消费位点');
        }
    }
}
