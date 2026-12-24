<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidBoundary;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;

/** @internal GTID 二次读取复核已知边界。文件定位沿消费流一次确定组尾。 */
final class SeekTarget
{
    private function __construct(
        public readonly string $file,
        public readonly int $start,
        public readonly int $limit,
        private readonly ?GtidIdentifier $expected,
        private readonly bool $allowAnonymous,
    ) {
    }

    public static function located(GtidBoundary $group): self
    {
        return new self($group->file, $group->start, $group->end, $group->gtid, false);
    }

    public static function position(BinlogPosition $at, Checkpoint $from, array $logs): self
    {
        $files = array_column($logs, 'Log_name');
        $i = array_search($at->file, $files, true);
        $first = array_search($from->file, $files, true);
        $same = $at->file === $from->file && $at->position === $from->position;
        if ($i === false || $first === false || $i < $first
            || $at->position < ($i === $first ? $from->position : 4)
            || (!$same && $at->position >= (int) $logs[$i]['File_size'])) {
            throw new CheckpointException(CheckpointError::INVALID_POSITION, '目标必须在断点至已有日志末尾之间');
        }
        return new self($at->file, $at->position, (int) $logs[$i]['File_size'], null, $from->gtidSet === null);
    }

    /** 以可空文件头位置为迭代键，只交出目标以前的物理事件。目标组不参与结构和集合演进。 */
    public function before(BinlogHistory $history, Checkpoint $from, iterable $events): \Generator
    {
        $group = null;
        foreach ($history->verified($from, $events) as $boundary => $event) {
            $file = $history->file;
            if ($event->type->isHeartbeat()) {
                continue;
            }
            if ($group !== null) {
                if ($file !== $this->file) {
                    throw BinlogHistory::mismatch($this->file, $this->start);
                }
                if ($group->isEnd($event)) {
                    return;
                }
                continue;
            }
            if ($file !== $this->file || $event->nextPosition <= $this->start) {
                yield $boundary => $event;
                unset($event);
                continue;
            }
            $named = $event->type->isNamedGtid();
            if ($this->expected !== null && (!$named || !$this->expected->matches($event->data)
                || $event->data->transactionLength() !== $this->limit - $this->start
                || $event->startPosition() !== $this->start)) {
                throw BinlogHistory::mismatch($file, $this->start);
            }
            if ($event->startPosition() !== $this->start
                || (!$named && !($this->allowAnonymous && $event->type === EventType::ANONYMOUS_GTID))) {
                throw new CheckpointException(CheckpointError::INVALID_POSITION, "{$file}:{$this->start} 不是有效事务组头");
            }
            $group = GtidBoundary::begin($event, $file, $this->limit,
                $named ? GtidIdentifier::fromGtid($event->data) : null);
        }
        throw BinlogHistory::mismatch($this->file, $this->limit);
    }
}
