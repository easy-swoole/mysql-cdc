<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\SubscriptionSession;
use Generator;

/** @internal 自动定位可省略文件开头已覆盖的事务。首个新 GTID 起恢复严格连续性检查。 */
final class GtidHandoff
{
    public static function open(
        Checkpoint $old, string $uuid, GtidSet $covered, Generator $events,
        SubscriptionSession $session, array $address,
    ): Generator {
        $file = null;
        $format = null;
        $floor = 4;
        $next = null;
        $files = array_column($session->history->files(), 'Log_name');
        $previous = false;
        foreach ($events as $event) {
            if ($session->isStopping()) {
                return;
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
                    $index = array_search($file, $files, true);
                    $adjacent = $index !== false && ($files[$index + 1] ?? null) === $target;
                    if (!$format || ($next !== null && $next !== $target)
                        || ($next === null && !$adjacent && ($event->nextPosition === 0 || ($event->flags & 0x20)))) {
                        throw BinlogHistory::mismatch($target, 4);
                    }
                    if ($event->nextPosition !== 0 && $event->startPosition() < $floor) {
                        throw BinlogHistory::mismatch($file, $floor);
                    }
                    if ($event->nextPosition !== 0 && !($event->flags & 0x20)) {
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
            if (!$format || !in_array($type, [EventType::GTID, EventType::GTID_TAGGED], true)
                || $covered->contains(GtidIdentifier::parse($event->data->identifier()))) {
                throw BinlogHistory::mismatch($file, $floor);
            }
            $start = new Checkpoint($uuid, $old->database, $file, $event->startPosition(), $old->tables,
                $old->schemaMetadata, $old->lowerCaseTableNames, $old->createdAt, $old->updatedAt,
                $old->eventTimestamp, $old->lastGtid, $old->gtidSet, $address);
            yield [new StartupSnapshot($start), self::remaining($format, $events), $old];
            return;
        }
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
