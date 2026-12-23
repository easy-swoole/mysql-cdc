<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Exception\BinlogException;

/** @internal 只读取一个文件的头部和完整组。指定 GTID 重置与首次建点共用此扫描。 */
final class GtidBaseline
{
    private ?GtidSet $set = null;

    public function value(): string
    {
        return (string) ($this->set ?? throw new BinlogException('无法重建初始 GTID 集合'));
    }

    public function scan(iterable $events, string $file, int $limit, ?GtidIdentifier $target = null): ?GtidBoundary
    {
        $this->set = null;
        $boundary = null;
        $end = 4;
        foreach ($events as $event) {
            if ($event->type->isHeartbeat() || $event->type === EventType::FORMAT_DESCRIPTION
                || ($event->type === EventType::ROTATE && $event->nextPosition === 0)) {
                continue;
            }
            $end = $event->nextPosition;
            if ($this->set === null) {
                $this->set = PreviousGtids::read($event);
                continue;
            }
            if ($boundary === null) {
                if (!in_array($event->type, [EventType::GTID, EventType::GTID_TAGGED], true)) {
                    if ($target && in_array($event->type, [EventType::STOP, EventType::ROTATE], true)) {
                        return null;
                    }
                    throw new BinlogException("{$file}:{$end} 无法识别完整 GTID 组");
                }
                $id = GtidIdentifier::parse($event->data->identifier());
                if ($this->set->contains($id)) {
                    throw new BinlogException("{$file}:{$end} 重复 GTID {$id}");
                }
                $boundary = GtidBoundary::begin($event, $file, $limit, $id);
            } elseif ($boundary->isEnd($event)) {
                $this->set->add($boundary->gtid);
                if ($target && (string) $boundary->gtid === (string) $target) {
                    return $boundary;
                }
                $boundary = null;
            }
        }
        // 文件头筛选已排除该文件时，定位器可能只交给本方法一个格式描述。
        if ($boundary || (!$target && (!$this->set || $end !== $limit))) {
            throw BinlogHistory::mismatch($file, $limit);
        }
        return null;
    }
}
