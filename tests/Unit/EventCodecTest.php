<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Buffer\EventCodec;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use PHPUnit\Framework\TestCase;
use UnexpectedValueException;

final class EventCodecTest extends TestCase
{
    /** 固定块内编号，模拟不同进程或重新编码后碰巧使用同一个对象编号。 */
    private static function block(int $number, string $definition): string
    {
        $repository = new SchemaRepository();
        $repository->apply('shop', "CREATE TABLE t ({$definition})");
        $table = $repository->getTable('shop', 't');
        $row = array_combine($table->getColumnNames(), [7, 9]);
        $block = EventCodec::encode([Event::dml(EventType::INSERT, 'shop', 't', $table, null, $row, 0, null)]);
        [$tables, $sql, $rows] = unserialize(EventCodec::verifiedBody($block), ['allowed_classes' => false]);
        $rows[0][3] = $number;
        $body = serialize([[$number => reset($tables)], $sql, $rows]);
        return hash('sha256', $body, true) . $body;
    }

    public function testSameNumberRequiresIdenticalColumnsAndMetadata(): void
    {
        $decoder = new EventCodec();
        $previous = null;
        foreach ([
            ['id INT NOT NULL, x INT NOT NULL, PRIMARY KEY (id)', ['id', 'x'], ['id']],
            ['id INT NOT NULL, x INT NOT NULL, PRIMARY KEY (x)', ['id', 'x'], ['x']],
            ['x INT NOT NULL, id INT NOT NULL, PRIMARY KEY (x)', ['x', 'id'], ['x']],
            ['x INT NOT NULL, y INT NOT NULL, PRIMARY KEY (x)', ['x', 'y'], ['x']],
        ] as [$definition, $columns, $key]) {
            $block = self::block(1, $definition);
            $event = $decoder->decode($block)[0];
            self::assertSame($columns, $event->getSchema()->getColumnNames());
            self::assertSame($key, $event->getPrimaryKey());
            self::assertNotSame($previous, $event->getSchema());
            $previous = $event->getSchema();
            self::assertSame($previous, $decoder->decode($block)[0]->getSchema());
        }

        $block[0] = ~$block[0];
        $this->expectException(UnexpectedValueException::class);
        $this->expectExceptionMessage('事件块校验失败');
        $decoder->decode($block);
    }

    public function testEvictedDefinitionCanBeRebuilt(): void
    {
        $decoder = new EventCodec();
        $first = self::block(1, 'id INT PRIMARY KEY, x INT');
        $original = $decoder->decode($first)[0];
        for ($i = 2; $i <= 9; ++$i) {
            $decoder->decode(self::block($i, "id INT PRIMARY KEY, x{$i} INT"));
        }
        $again = $decoder->decode($first)[0];
        self::assertEquals($original, $again);
        self::assertNotSame($original->getSchema(), $again->getSchema());
        self::assertNotSame($again->getSchema(), (new EventCodec())->decode($first)[0]->getSchema());
    }
}
