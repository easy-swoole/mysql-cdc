<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;

/** @internal 同一个物理日志组的两个可恢复边界。 */
final class GtidBoundary
{
    public function __construct(
        public readonly string $file,
        public readonly int $start,
        public readonly int $end,
        public readonly GtidIdentifier $gtid,
    ) {
    }

    public static function begin(Event $event, string $file, int $limit, GtidIdentifier $gtid): self
    {
        $start = $event->startPosition();
        $length = $event->data->transactionLength();
        if ($length === null || $length <= strlen($event->raw) || $length > $limit - $start) {
            throw new CheckpointException(
                CheckpointError::INVALID_POSITION, "无法验证 {$file}:{$start} 的 GTID 日志组长度");
        }
        return new self($file, $start, $start + $length, $gtid);
    }

    /** 两次读取共用组尾规则。QUERY 可能是组内 DDL，不能据此提前结束。 */
    public function isEnd(Event $event): bool
    {
        $type = $event->type;
        $terminal = $type === EventType::XID || $type === EventType::XA_PREPARE;
        if (in_array($type, [
            EventType::ROTATE, EventType::STOP, EventType::FORMAT_DESCRIPTION, EventType::PREVIOUS_GTIDS,
            EventType::GTID, EventType::GTID_TAGGED, EventType::ANONYMOUS_GTID,
        ], true) || $event->nextPosition > $this->end
            || ($terminal && $event->nextPosition < $this->end)
            || ($event->nextPosition === $this->end && !$terminal && $type !== EventType::QUERY)) {
            throw BinlogHistory::mismatch($this->file, $this->end);
        }
        return $event->nextPosition === $this->end;
    }

    /**
     * 只向订阅层交出 B 之前的事件。复核目标标识、长度和完整边界，不提前应用目标组。
     * @param iterable<string,Event> $events 由 BinlogHistory 验证的连续事件，键为所属文件。
     */
    public function before(iterable $events): \Generator
    {
        $atStart = $inTarget = false;
        foreach ($events as $file => $event) {
            if ($event->type->isHeartbeat()) {
                continue;
            }
            if (!$inTarget) {
                if (!$atStart && ($file !== $this->file || $event->nextPosition <= $this->start)) {
                    $atStart = $file === $this->file && $event->nextPosition === $this->start;
                    yield $event;
                    continue;
                }
                if ($file !== $this->file || $event->startPosition() !== $this->start
                    || !in_array($event->type, [EventType::GTID, EventType::GTID_TAGGED], true)
                    || !$this->gtid->matches($event->data)
                    || $event->data->transactionLength() !== $this->end - $this->start) {
                    throw BinlogHistory::mismatch($this->file, $this->start);
                }
                $inTarget = true;
            } elseif ($this->isEnd($event)) {
                return;
            }
        }
        throw BinlogHistory::mismatch($this->file, $this->end);
    }
}
