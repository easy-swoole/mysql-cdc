<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Gtid;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use Generator;

/** @internal 自动定位可省略文件开头已覆盖的事务。首个新 GTID 起恢复严格连续性检查。 */
final class GtidHandoff
{
    /** @return null|array{BinlogPosition,Generator} 停止时没有候选位置。 */
    public static function open(
        string $uuid, GtidSet $covered, Generator $events, BinlogHistory $history, callable $stopping,
    ): ?array {
        $file = null;
        $format = null;
        $floor = 4;
        $next = null;
        $previous = false;
        foreach ($events as $event) {
            if ($stopping()) {
                return null;
            }
            $type = $event->type;
            if ($type->isHeartbeat()) {
                continue;
            }
            if ($type === EventType::ROTATE) {
                $target = $event->data->file;
                if ($event->data->position !== 4 || $target === '' || $target === $file) {
                    throw BinlogHistory::mismatch($target, 4);
                }
                if ($file !== null) {
                    if (!$format) {
                        throw BinlogHistory::mismatch($target, 4);
                    }
                    if ($history->verifyRotation($event, $file, $floor, $next, prefix: true)) {
                        $next = $target;
                        continue;
                    }
                }
                $file = $target;
                $floor = 4;
                $format = $next = null;
                $previous = false;
                continue;
            }
            if ($next !== null && $type === EventType::FORMAT_DESCRIPTION) {
                $file = $next;
                $next = $format = null;
                $floor = 4;
                $previous = false;
            }
            if ($file === null || $next !== null || $event->startPosition() < $floor) {
                throw BinlogHistory::mismatch($file ?? '', $floor);
            }
            if (!$format && $type === EventType::FORMAT_DESCRIPTION && $event->startPosition() === 4) {
                $format = $event;
                $floor = $event->nextPosition;
                continue;
            }
            if ($format && !$previous && $type === EventType::PREVIOUS_GTIDS && $event->startPosition() === $floor) {
                if (!PreviousGtids::read($event)->subtract($covered)->isEmpty()) {
                    throw BinlogHistory::mismatch($file, $floor);
                }
                $previous = true;
                $floor = $event->nextPosition;
                continue;
            }
            if (!$format || !$type->isNamedGtid()
                || $covered->contains(GtidIdentifier::fromGtid($event->data))) {
                throw BinlogHistory::mismatch($file, $floor);
            }
            $position = new BinlogPosition($file, $event->startPosition(), $uuid);
            return [$position, self::remaining($format, $events)];
        }
        return null;
    }

    /** 格式描述只提供版本，随后交还当前 GTID 及其后的完整流。 */
    private static function remaining(Event $format, Generator $events): Generator
    {
        yield $format;
        while ($events->valid()) {
            yield $events->current();
            $events->next();
        }
    }
}
