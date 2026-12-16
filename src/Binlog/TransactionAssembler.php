<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\NamedRow;
use EasySwoole\MysqlCdc\Event as ChangeEvent;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Transaction;

/** @internal 每条复制流独占。只保留当前事务，不在语句结束或心跳时交付。 */
final class TransactionAssembler
{
    private ?int $start = null;
    private ?string $gtid = null;
    private bool $begun = false;
    private ?string $sql = null;
    private bool $hasDdl = false;
    /** @var list<ChangeEvent> */
    private array $changes = [];

    public function __construct(private readonly string $serverUuid)
    {
    }

    public function add(NamedRow $row): void
    {
        $this->changes[] = ChangeEvent::row($row, $this->sql);
    }

    public function accept(Event $event, string $file, ?ChangeEvent $ddl): ?Transaction
    {
        $data = $event->data;
        switch ($event->type) {
            case EventType::ROTATE:
            case EventType::FORMAT_DESCRIPTION:
            case EventType::STOP:
                $this->finish();
                break;
            case EventType::GTID_TAGGED:
            case EventType::XA_PREPARE:
                throw new BinlogException("暂不支持 {$event->type->name} 事务");
            case EventType::GTID:
            case EventType::ANONYMOUS_GTID:
                $this->finish();
                $this->start = self::position($event);
                if ($event->type === EventType::GTID) {
                    $this->gtid = "{$data->sid}:{$data->gno}";
                }
                break;
            case EventType::QUERY:
                $this->start ??= self::position($event);
                $control = strtoupper(trim($data->sql, " \t\r\n;"));
                if (str_starts_with($control, 'XA ')) {
                    throw new BinlogException('暂不支持 XA 事务');
                }
                if ($control === 'BEGIN') {
                    if ($this->begun) {
                        throw new BinlogException('事务重复 BEGIN');
                    }
                    $this->begun = true;
                    break;
                }
                if ($control === 'COMMIT' || $control === 'ROLLBACK') {
                    if (!$this->begun) {
                        throw new BinlogException("{$control} 缺少 BEGIN");
                    }
                    if ($control === 'ROLLBACK') {
                        if ($this->hasDdl) {
                            throw new BinlogException('含 DDL 的事务回滚，无法继续使用临时结构');
                        }
                        $this->changes = [];
                    }
                    return $this->commit($event, $file, null);
                }
                if ($ddl !== null) {
                    $this->changes[] = $ddl;
                    $this->hasDdl = true;
                }
                // ROW 模式的 CREATE TABLE ... SELECT 在 BEGIN 与 XID 之间还会出现建表 QUERY。
                if (!$this->begun) {
                    return $this->commit($event, $file, $data->ddlXid);
                }
                break;
            case EventType::ROWS_QUERY:
                $this->sql = $data->sql;
                break;
            case EventType::TABLE_MAP:
                if (!$this->begun) {
                    throw new BinlogException('TABLE_MAP 缺少事务起点');
                }
                break;
            case EventType::WRITE_ROWS:
            case EventType::UPDATE_ROWS:
            case EventType::DELETE_ROWS:
                if ($data->flags & 1) {
                    $this->sql = null;
                }
                break;
            case EventType::XID:
                if (!$this->begun) {
                    throw new BinlogException('XID 缺少 BEGIN');
                }
                return $this->commit($event, $file, $data->xid);
        }
        return null;
    }

    private static function position(Event $event): int
    {
        $start = $event->nextPosition - strlen($event->raw);
        if ($start < 4) {
            throw new BinlogException('无效的事务起始位置');
        }
        return $start;
    }

    private function commit(Event $end, string $file, int|string|null $xid): Transaction
    {
        if ($end->nextPosition <= $this->start) {
            throw new BinlogException('无效的事务结束位置');
        }
        $transaction = new Transaction($this->gtid, $xid, $end->serverId, $this->serverUuid,
            $file, $this->start, $end->nextPosition, $end->timestamp, $this->changes);
        $this->start = $this->gtid = $this->sql = null;
        $this->begun = $this->hasDdl = false;
        $this->changes = [];
        return $transaction;
    }

    public function finish(): void
    {
        if ($this->start !== null) {
            throw new BinlogException('事务尚未结束，无法确认消费位点');
        }
    }
}
