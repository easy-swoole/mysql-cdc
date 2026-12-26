<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Buffer;

use EasySwoole\MysqlCdc\Binlog\Data\RowsQuery;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Schema\Table;
use Generator;
use UnexpectedValueException;

/** @internal 临时文件与 XA 共用事件块。历史表定义在块内复用，来源只允许延续上一块末尾的语句。 */
final class EventCodec
{
    public const BLOCK_BYTES = 262144;
    private const TABLE_LIMIT = 8;

    /** @var array<int,array{array,Table}> 单次读取的原始定义和不可变结构。 */
    private array $tableCache = [];

    /** 估算 PHP 事件及镜像开销，连续行共享同一条来源语句。 */
    public static function estimate(Event $event, ?RowsQuery $last): int
    {
        $source = $event->source();
        $bytes = 256 + ($source !== null && $source !== $last ? strlen($source->sql) : 0);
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
        foreach ([$event->beforeMembers, $event->afterMembers] as $members) {
            if ($members) {
                $bytes += 128 + 64 * count($members);
            }
        }
        return $bytes;
    }

    /** @param list<Event> $events @return Generator<int,list<Event>> */
    public static function groups(array $events, ?RowsQuery $last = null): Generator
    {
        $rows = [];
        $bytes = 0;
        foreach ($events as $event) {
            $bytes += self::estimate($event, $last);
            $rows[] = $event;
            $last = $event->source();
            if ($bytes >= self::BLOCK_BYTES) {
                yield $rows;
                $rows = [];
                $bytes = 0;
            }
        }
        if ($rows) {
            yield $rows;
        }
    }

    /** @param list<Event> $events @return Generator<int,string> */
    public static function blocks(array $events): Generator
    {
        $previous = null;
        foreach (self::groups($events) as $rows) {
            yield self::encode($rows, $previous);
            $previous = $rows[array_key_last($rows)]->source();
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
    public static function encode(array $events, ?RowsQuery $previous = null): string
    {
        $tables = $floats = $rows = $statements = [];
        $last = null;
        $sqlId = null;
        foreach ($events as $event) {
            if ($event->getType() === EventType::DDL) {
                // DDL 始终由事务持有，文件中只放位置引用。XA 不接受 DDL。
                $last = $sqlId = null;
                $rows[] = spl_object_id($event);
                continue;
            }
            $schema = $event->getSchema();
            $id = spl_object_id($schema);
            $tables[$id] ??= SnapshotCodec::encodeTable($schema);
            $columns = $floats[$id] ??= self::floatingColumns($schema);
            $source = $event->source();
            if ($source !== $last) {
                $last = $source;
                $sqlId = null;
                if ($source !== null) {
                    // -1 只允许出现在块首的连续行。其余语句各自保存一次原文。
                    if (!$rows && $source === $previous) {
                        $sqlId = -1;
                    } else {
                        $sqlId = count($statements);
                        $statements[] = $source->sql;
                    }
                }
            }
            $rows[] = [$event->getType()->value, $event->getDatabase(), $event->getTable(), $id,
                self::convertFloats($event->getBefore(), $columns, true),
                self::convertFloats($event->getAfter(), $columns, true), $event->getTimestamp(),
                $sqlId, $event->beforeMembers, $event->afterMembers];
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

    private static function unpack(string $block): array
    {
        $body = self::verifiedBody($block);
        $data = @unserialize($body, ['allowed_classes' => false]);
        if (!is_array($data) || !array_is_list($data) || count($data) !== 3
            || !is_array($data[0]) || !array_is_list($data[1]) || !$data[2] || !array_is_list($data[2])) {
            throw new UnexpectedValueException('无效事件块');
        }
        return $data;
    }

    /** 文件倒序或跳读时直接读取来源块，不解码其中的行。 */
    public static function lastSource(string $block): RowsQuery
    {
        [, $sql, $rows] = self::unpack($block);
        $id = $rows[array_key_last($rows)][7] ?? null;
        if (!is_int($id) || !is_string($sql[$id] ?? null)) {
            throw new UnexpectedValueException('找不到来源语句');
        }
        return new RowsQuery($sql[$id]);
    }

    private function table(int $id, array $definition): Table
    {
        // 编号只用于查找候选。重编码后可能复用旧编号，须严格核对列序、类型和完整元数据。
        $entry = $this->tableCache[$id] ?? null;
        if ($entry !== null && $entry[0] === $definition) {
            return $entry[1];
        }
        $table = SnapshotCodec::decodeTable(...$definition);
        if ($entry === null && count($this->tableCache) >= self::TABLE_LIMIT) {
            unset($this->tableCache[array_key_first($this->tableCache)]);
        }
        $this->tableCache[$id] = [$definition, $table];
        return $table;
    }

    /** @return list<Event> */
    public function decode(string $block, array $ddl = [], ?RowsQuery $previous = null): array
    {
        [$tables, $sql, $rows] = self::unpack($block);
        foreach ($sql as $id => $text) {
            if (!is_string($text)) {
                throw new UnexpectedValueException('来源 SQL 类型错误');
            }
            $sql[$id] = new RowsQuery($text);
        }
        if ($previous !== null) {
            $sql[-1] = $previous;
        }
        $schemas = $floats = [];
        foreach ($rows as $i => $row) {
            if (is_int($row) && isset($ddl[$row])) {
                unset($sql[-1]);
                $rows[$i] = $ddl[$row];
                continue;
            }
            if (!is_array($row) || !array_is_list($row) || count($row) !== 10) {
                throw new UnexpectedValueException('行记录不完整');
            }
            [$type, $database, $name, $id, $before, $after, $timestamp, $sqlId, $beforeMembers, $afterMembers] = $row;
            $kind = EventType::from($type);
            if (!isset($tables[$id]) || $kind === EventType::DDL
                || ($kind === EventType::INSERT ? $before !== null : !is_array($before))
                || ($kind === EventType::DELETE ? $after !== null : !is_array($after))
                || ($sqlId !== null && (!is_int($sqlId) || !isset($sql[$sqlId])))) {
                throw new UnexpectedValueException('行镜像、表结构或 SQL 引用无效');
            }
            if ($sqlId !== -1) {
                unset($sql[-1]);
            }
            $schemas[$id] ??= $this->table($id, $tables[$id]);
            $columns = $floats[$id] ??= self::floatingColumns($schemas[$id]);
            $rows[$i] = Event::dml($kind, $database, $name, $schemas[$id],
                self::convertFloats($before, $columns, false), self::convertFloats($after, $columns, false),
                $timestamp, $sqlId === null ? null : $sql[$sqlId], $beforeMembers, $afterMembers);
        }
        return $rows;
    }
}
