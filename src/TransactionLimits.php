<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Event as BinlogEvent;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Exception\TransactionLimitException;

/** @internal 实时组装和恢复待决 XA 使用相同阈值。 */
final class TransactionLimits
{
    private function __construct(private readonly int $events, private readonly int $bytes)
    {
    }

    public static function fromConfig(Config $config): ?self
    {
        $events = $config->getMaxTransactionEvents();
        $bytes = $config->getMaxTransactionBytes();
        return $events || $bytes ? new self($events, $bytes) : null;
    }

    /** 每个物理事件检查一次。无组头的 QUERY 本身也是一个可能的起点。 */
    public function checkPhysical(BinlogEvent $event, string $file, ?int $start, ?string $gtid): void
    {
        if (!$this->bytes || $event->type->isHeartbeat()) {
            return;
        }
        if ($start === null) {
            if (!$event->type->isGroupHeader() && $event->type !== EventType::QUERY) {
                return;
            }
            $start = $event->startPosition();
            $gtid = $event->type->isNamedGtid() ? $event->data->identifier() : null;
        }
        $this->checkBytes($file, $start, $gtid, $event->nextPosition);
    }

    public function checkBytes(string $file, int $start, ?string $gtid, int $end): void
    {
        if ($this->bytes && $end - $start > $this->bytes) {
            throw new TransactionLimitException($file, $start, $gtid, 'maxTransactionBytes', $this->bytes, $end - $start);
        }
    }

    public function checkEvents(string $file, int $start, ?string $gtid, int $count): void
    {
        if ($this->events && $count > $this->events) {
            throw new TransactionLimitException($file, $start, $gtid, 'maxTransactionEvents', $this->events, $count);
        }
    }
}
