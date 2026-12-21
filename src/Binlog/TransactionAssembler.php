<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\NamedRow;
use EasySwoole\MysqlCdc\Event as ChangeEvent;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionStatus;

/** @internal 每条复制流独占。只保留当前事务，不在语句结束或心跳时交付。 */
final class TransactionAssembler
{
    private ?int $start = null;
    private ?string $gtid = null;
    private bool $begun = false;
    private ?string $xaId = null;
    private bool $xaEnded = false;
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
                if ($event->type !== EventType::ANONYMOUS_GTID) {
                    $tag = $data->tag === null ? '' : $data->tag . ':';
                    $this->gtid = "{$data->sid}:{$tag}{$data->gno}";
                }
                break;
            case EventType::QUERY:
                $this->start ??= self::position($event);
                $control = strtoupper(trim($data->sql, " \t\r\n;"));
                if (preg_match('/^XA\s/', $control)) {
                    return $this->xa($event, $file, $control);
                }
                if ($this->xaId !== null) {
                    // ROW 日志中的行镜像已反映保存点回滚结果，保存点不结束分支。
                    if (!$this->xaEnded && preg_match(
                        '/^(?:SAVEPOINT|RELEASE\s+SAVEPOINT|ROLLBACK(?:\s+WORK)?\s+TO(?:\s+SAVEPOINT)?)\s+\S/', $control
                    )) {
                        break;
                    }
                    throw new BinlogException('XA 分支中出现非 XA 控制语句');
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
                    if ($control === 'ROLLBACK' && $this->hasDdl) {
                        throw new BinlogException('含 DDL 的事务回滚，无法继续使用临时结构');
                    }
                    return $this->complete($event, $file, null, status: $control === 'ROLLBACK'
                        ? TransactionStatus::ROLLED_BACK : TransactionStatus::COMMITTED);
                }
                if ($ddl !== null) {
                    $this->changes[] = $ddl;
                    $this->hasDdl = true;
                }
                // ROW 模式的 CREATE TABLE ... SELECT 在 BEGIN 与 XID 之间还会出现建表 QUERY。
                if (!$this->begun) {
                    return $this->complete($event, $file, $data->ddlXid);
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
            case EventType::DELETE_ROWS:
                if ($data->flags & 1) {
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

    private function xa(Event $event, string $file, string $sql): ?Transaction
    {
        // MySQL 写 binlog 时会把客户端给出的 XID 转为规范的十六进制形式。
        $pattern = "/^XA\s+(START|END|COMMIT|ROLLBACK)\s+X'((?:[0-9A-F]{2}){0,64})',"
            . "\s*X'((?:[0-9A-F]{2}){0,64})',\s*([0-9]{1,10})$/D";
        if (!preg_match($pattern, $sql, $parts) || (int) $parts[4] > 0xffffffff) {
            throw new BinlogException('无法识别 XA 语句或分支标识');
        }
        $id = sprintf("X'%s',X'%s',%d", strtolower($parts[2]), strtolower($parts[3]), $parts[4]);
        if ($parts[1] === 'END') {
            if ($id !== $this->xaId || $this->xaEnded) {
                throw new BinlogException('XA END 与当前分支不匹配');
            }
            $this->xaEnded = true;
            return null;
        }
        if ($this->begun) {
            if ($parts[1] === 'ROLLBACK' && $this->xaEnded && $id === $this->xaId) {
                return $this->complete($event, $file, null, XaPhase::DIRECT_ROLLBACK);
            }
            throw new BinlogException('当前事务尚未结束，无法开始另一段 XA');
        }
        $this->xaId = $id;
        if ($parts[1] === 'START') {
            $this->begun = true;
            return null;
        }
        return $this->complete($event, $file, null, $parts[1] === 'COMMIT' ? XaPhase::COMMIT : XaPhase::ROLLBACK);
    }

    private static function position(Event $event): int
    {
        $start = $event->nextPosition - strlen($event->raw);
        if ($start < 4) {
            throw new BinlogException('无效的事务起始位置');
        }
        return $start;
    }

    private function complete(
        Event $end, string $file, int|string|null $xid, ?XaPhase $phase = null,
        TransactionStatus $status = TransactionStatus::COMMITTED,
    ): Transaction {
        if ($end->nextPosition <= $this->start) {
            throw new BinlogException('无效的事务结束位置');
        }
        $transaction = new Transaction($this->gtid, $xid, $end->serverId, $this->serverUuid,
            $file, $this->start, $end->nextPosition, $end->timestamp, $this->changes, $phase, $this->xaId, status: $status);
        $this->xaId = null;
        $this->xaEnded = false;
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
