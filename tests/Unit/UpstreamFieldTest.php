<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\FieldCases;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class UpstreamFieldTest extends TestCase
{
    public static function cases(): Generator
    {
        foreach (['80-minimal', '84-full'] as $mode) {
            $file = __DIR__ . "/../fixtures/binlog/upstream-{$mode}.json";
            $fixtures = json_decode(file_get_contents($file), true, flags: JSON_THROW_ON_ERROR);
            foreach (FieldCases::upstream() as $name => [$columns, , $expected]) {
                yield "{$name}/{$mode}" => [$columns, $expected, $fixtures[$name]];
                unset($fixtures[$name]);
            }
            if ($fixtures) {
                throw new \LogicException('存在没有断言的字段样本：' . implode(',', array_keys($fixtures)));
            }
        }
    }

    /** 实机用字典建表，此处从相同 DDL 构建历史结构，经 SchemaDecoder 验证具名行。 */
    #[DataProvider('cases')]
    public function testNamedImages(string $columns, array $values, array $hex): void
    {
        $decoder = new EventDecoder(Checksum::CRC32);
        $events = array_map(static fn(string $line): Event => $decoder->decode(hex2bin($line)), $hex);
        $map = $events[0]->data;
        $schema = new SchemaRepository();
        $schema->apply($map->database, "CREATE TABLE {$map->table} (id INT PRIMARY KEY, {$columns}) DEFAULT CHARSET=utf8mb4");
        $snapshot = $schema->snapshot($map->database);
        $start = new Checkpoint('source', $map->database, 'log.1', $events[0]->startPosition(),
            $snapshot['tables'], $snapshot['metadata'], 0);
        $names = $schema->getTable($map->database, $map->table)->getColumnNames();
        if (count($names) === 2) {
            self::assertSame(explode(' ', $columns, 2)[0], $names[1]);
        }
        $before = array_combine($names, [1, ...$values]);
        $after = ['id' => 3] + $before;
        $empty = ['id' => 2] + array_fill_keys($names, null);
        $images = [];
        foreach ((new SchemaDecoder($start))->decode($events) as $row) {
            self::assertSame($map->table, $row->table);
            $images[] = [$row->before, $row->after];
        }
        self::assertSame([[null, $before], [null, $empty], [$before, $after], [$after, null]], $images);
    }
}
