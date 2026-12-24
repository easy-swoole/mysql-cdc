<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Gtid;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\GroupLength;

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
        return new self($file, $event->startPosition(), GroupLength::declaredEnd($event, $file, $limit), $gtid);
    }

    /** 两次读取共用组尾规则。QUERY 可能是组内 DDL，不能据此提前结束。 */
    public function isEnd(Event $event): bool
    {
        $type = $event->type;
        if ($type->isGroupHeader() || in_array($type, [
            EventType::ROTATE, EventType::STOP, EventType::FORMAT_DESCRIPTION, EventType::PREVIOUS_GTIDS,
        ], true)) {
            throw BinlogHistory::mismatch($this->file, $this->end);
        }
        $closed = match ($type) {
            EventType::XID, EventType::XA_PREPARE, EventType::TRANSACTION_PAYLOAD => true,
            EventType::QUERY => null,
            default => false,
        };
        GroupLength::check($event, $this->file, $this->end, $closed);
        return $event->nextPosition === $this->end;
    }
}
