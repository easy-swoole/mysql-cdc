<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\GtidSet;
use EasySwoole\MysqlCdc\Binlog\PreviousGtids;
use EasySwoole\MysqlCdc\Exception\CheckpointException;

/** @internal 当前流已处理的完整组。只有提交时才序列化，断线后随会话丢弃。 */
final class GtidProgress
{
    public readonly GtidSet $set;
    private ?GtidIdentifier $current = null;
    private ?int $end = null;

    /** @param array{host:string,port:int} $address */
    public function __construct(
        public readonly string $uuid,
        public readonly array $address,
        string $set,
    ) {
        $this->set = GtidSet::parse($set);
    }

    /** 收到组头即拒绝匿名或重复组，只有完整且未覆盖的组才允许交付。 */
    public function observe(Event|Transaction $item): ?GtidIdentifier
    {
        if ($item instanceof Transaction) {
            $id = $this->current;
            if ($id === null || (string) $id !== $item->getGtid()
                || ($this->end !== null && $this->end !== $item->getEndPosition())) {
                throw new CheckpointException(CheckpointError::HISTORY_MISMATCH, 'GTID 与实际事务边界不一致');
            }
            $this->current = $this->end = null;
            return $id;
        }
        if ($item->type === EventType::PREVIOUS_GTIDS) {
            $missing = PreviousGtids::read($item)->subtract($this->set);
            if (!$missing->isEmpty()) {
                throw new CheckpointException(CheckpointError::HISTORY_MISMATCH, "轮转前缺少 GTID：{$missing}");
            }
        } elseif ($item->type === EventType::ANONYMOUS_GTID) {
            throw new CheckpointException(CheckpointError::HISTORY_MISMATCH, 'GTID 模式不能接收匿名组');
        } elseif ($item->type === EventType::GTID || $item->type === EventType::GTID_TAGGED) {
            $id = GtidIdentifier::parse($item->data->identifier());
            if ($this->current !== null || $this->set->contains($id)) {
                throw new CheckpointException(CheckpointError::HISTORY_MISMATCH, "GTID 组重叠或已被覆盖：{$id}");
            }
            $this->current = $id;
            $length = $item->data->transactionLength();
            $this->end = $length === null ? null : $item->startPosition() + $length;
        }
        return null;
    }

    public static function from(Checkpoint $checkpoint, ?array $address = null): ?self
    {
        return $checkpoint->gtidSet === null ? null : new self(
            $checkpoint->serverUuid, $address ?? $checkpoint->sourceAddress, $checkpoint->gtidSet);
    }
}
