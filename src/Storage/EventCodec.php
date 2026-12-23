<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Schema\Table;
use Generator;
use UnexpectedValueException;

/** @internal 临时文件与 XA 共用的独立事件块。块内共享历史表定义和来源 SQL。 */
final class EventCodec
{
    public const BLOCK_BYTES = 262144;

    /** 估算 PHP 事件及镜像开销，连续行共享同一条来源语句。 */
    public static function estimate(Event $event, ?string $lastSql): int
    {
        $sql = $event->getSql();
        $bytes = 256 + ($sql !== null && $sql !== $lastSql ? strlen($sql) : 0);
        foreach ([$event->getBefore(), $event->getAfter()] as $image) {
            if ($image !== null) {
                $bytes += 128 + count($image) * 64;
                foreach ($image as $value) {
                    if (is_string($value)) {
                        $bytes += strlen($value);
                    }
                }
            }
        }
        return $bytes;
    }

    /** @param list<Event> $events @return Generator<int,string> */
    public static function blocks(array $events): Generator
    {
        $rows = [];
        $bytes = 0;
        $last = null;
        foreach ($events as $event) {
            $bytes += self::estimate($event, $last);
            $rows[] = $event;
            $last = $event->getSql();
            if ($bytes >= self::BLOCK_BYTES) {
                yield self::encode($rows);
                $rows = [];
                $bytes = 0;
                $last = null;
            }
        }
        if ($rows) {
            yield self::encode($rows);
        }
    }

    /** @return list<string> */
    private static function floatingColumns(Table $schema): array
    {
        $names = [];
        foreach ($schema->columns() as $column) {
            if ($column->columnType->base->isFloatingPoint()) {
                $names[] = $column->name;
            }
        }
        return $names;
    }

    /** 仅处理有值的浮点列，避免 serialize_precision 舍入。缺列与 NULL 原样保留。 */
    private static function convertFloats(?array $image, array $columns, bool $encode): ?array
    {
        if ($image === null) {
            return null;
        }
        foreach ($columns as $name) {
            if (!isset($image[$name])) {
                continue;
            }
            if ($encode) {
                $image[$name] = pack('e', $image[$name]);
            } else {
                if (!is_string($image[$name]) || strlen($image[$name]) !== 8) {
                    throw new \UnexpectedValueException('浮点列编码长度异常');
                }
                $image[$name] = unpack('e', $image[$name])[1];
            }
        }
        return $image;
    }

    /** @param list<Event> $events */
    public static function encode(array $events): string
    {
        $tables = $floats = $rows = $sqlIds = $statements = [];
        foreach ($events as $event) {
            if ($event->getType() === EventType::DDL) {
                // DDL 始终由事务持有，文件中只放位置引用。XA 不接受 DDL。
                $rows[] = spl_object_id($event);
                continue;
            }
            $schema = $event->getSchema();
            $id = spl_object_id($schema);
            $tables[$id] ??= SnapshotCodec::encodeTable($schema);
            $columns = $floats[$id] ??= self::floatingColumns($schema);
            $sql = $event->getSql();
            if ($sql !== null && !isset($sqlIds[$sql])) {
                $sqlIds[$sql] = count($statements);
                $statements[] = $sql;
            }
            $rows[] = [$event->getType()->value, $event->getDatabase(), $event->getTable(), $id,
                self::convertFloats($event->getBefore(), $columns, true),
                self::convertFloats($event->getAfter(), $columns, true), $event->getTimestamp(),
                $sql === null ? null : $sqlIds[$sql]];
        }
        $body = serialize([$tables, $statements, $rows]);
        return hash('sha256', $body, true) . $body;
    }

    public static function verifiedBody(string $block): string
    {
        $body = substr($block, 32);
        if (!hash_equals(substr($block, 0, 32), hash('sha256', $body, true))) {
            throw new UnexpectedValueException('事件块校验失败');
        }
        return $body;
    }

    /** @return list<Event> */
    public static function decode(string $block, array $ddl = []): array
    {
        $body = self::verifiedBody($block);
        $data = @unserialize($body, ['allowed_classes' => false]);
        if (!is_array($data) || !array_is_list($data) || count($data) !== 3
            || !is_array($data[0]) || !array_is_list($data[1]) || !$data[2] || !array_is_list($data[2])) {
            throw new UnexpectedValueException('无效事件块');
        }
        [$tables, $sql, $rows] = $data;
        unset($data, $body);
        $schemas = $floats = [];
        foreach ($rows as $i => $row) {
            if (is_int($row) && isset($ddl[$row])) {
                $rows[$i] = $ddl[$row];
                continue;
            }
            if (!is_array($row) || !array_is_list($row) || count($row) !== 8) {
                throw new UnexpectedValueException('行记录不完整');
            }
            [$type, $database, $name, $id, $before, $after, $timestamp, $sqlId] = $row;
            $kind = EventType::from($type);
            if (!isset($tables[$id]) || $kind === EventType::DDL
                || ($kind === EventType::INSERT ? $before !== null : !is_array($before))
                || ($kind === EventType::DELETE ? $after !== null : !is_array($after))
                || ($sqlId !== null && (!is_int($sqlId) || !is_string($sql[$sqlId] ?? null)))) {
                throw new UnexpectedValueException('行镜像、表结构或 SQL 引用无效');
            }
            $schemas[$id] ??= SnapshotCodec::decodeTable(...$tables[$id]);
            $columns = $floats[$id] ??= self::floatingColumns($schemas[$id]);
            $rows[$i] = Event::dml($kind, $database, $name, $schemas[$id],
                self::convertFloats($before, $columns, false), self::convertFloats($after, $columns, false),
                $timestamp, $sqlId === null ? null : $sql[$sqlId]);
        }
        return $rows;
    }
}
