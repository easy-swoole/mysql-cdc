<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

/** @internal 同一个物理日志组的两个可恢复边界。 */
final class GtidBoundary
{
    public function __construct(
        public readonly string $file,
        public readonly int $start,
        public readonly string $beforeDigest,
        public readonly int $end,
        public readonly string $afterDigest,
    ) {
    }

    /**
     * 前半段交还订阅层。B 至 E 只复核物理位置与首次读取的摘要，不改变候选状态。
     * @param iterable<Event> $events
     */
    public function before(iterable $events, BinlogHistory $history): \Generator
    {
        $position = $this->start;
        $digest = null;
        foreach ($events as $event) {
            if ($event->type->isHeartbeat()) {
                continue;
            }
            if ($digest === null) {
                if ($history->file !== $this->file || $event->nextPosition <= $this->start) {
                    yield $event;
                    continue;
                }
                if ($history->digest !== $this->beforeDigest) {
                    throw BinlogHistory::mismatch($this->file, $this->start);
                }
                $digest = $this->beforeDigest;
            }
            if ($event->startPosition() !== $position || $event->nextPosition > $this->end) {
                throw BinlogHistory::mismatch($this->file, $position);
            }
            $digest = BinlogHistory::extend($digest, $event);
            $position = $event->nextPosition;
        }
        if ($position !== $this->end || $digest !== $this->afterDigest) {
            throw BinlogHistory::mismatch($this->file, $this->end);
        }
    }
}
