<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Gtid;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;

/** @internal 同一个物理日志组的两个可恢复边界。 */
final class GtidBoundary
{
    public function __construct(
        public readonly string $file,
        public readonly int $start,
        public readonly int $end,
        public readonly ?GtidIdentifier $gtid,
    ) {
    }

    public static function begin(Event $event, string $file, int $limit, ?GtidIdentifier $gtid): self
    {
        $start = $event->startPosition();
        $length = $event->data->transactionLength();
        if ($length === null || $length <= strlen($event->raw) || $length > $limit - $start) {
            throw new CheckpointException(
                CheckpointError::INVALID_POSITION, "无法验证 {$file}:{$start} 的日志组长度");
        }
        return new self($file, $start, $start + $length, $gtid);
    }

    /** 两次读取共用组尾规则。QUERY 可能是组内 DDL，不能据此提前结束。 */
    public function isEnd(Event $event): bool
    {
        $type = $event->type;
        $terminal = $type === EventType::XID || $type === EventType::XA_PREPARE || $type === EventType::TRANSACTION_PAYLOAD;
        if ($type->isGroupHeader() || in_array($type, [
            EventType::ROTATE, EventType::STOP, EventType::FORMAT_DESCRIPTION, EventType::PREVIOUS_GTIDS,
        ], true) || $event->nextPosition > $this->end
            || ($terminal && $event->nextPosition < $this->end)
            || ($event->nextPosition === $this->end && !$terminal && $type !== EventType::QUERY)) {
            throw BinlogHistory::mismatch($this->file, $this->end);
        }
        return $event->nextPosition === $this->end;
    }
}
