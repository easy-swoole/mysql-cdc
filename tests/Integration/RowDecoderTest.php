<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\RowDecoder;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\FieldCases;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\Mysqli\Protocol\Connection;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;

final class RowDecoderTest extends MySqlTestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(19008);
        $this->config->setTimeout(3.0);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-values-'));
    }

    protected function tearDown(): void
    {
        $this->removeCheckpoint();
    }

    public static function cases(): Generator
    {
        yield from FieldCases::upstream();
        yield from FieldCases::boundaries();
        yield '整数符号跨字节及极值' => [
            'a TINYINT, b TINYINT UNSIGNED, c SMALLINT, d SMALLINT UNSIGNED,
             e MEDIUMINT, f MEDIUMINT UNSIGNED, g INT, h INT UNSIGNED, i BIGINT, j BIGINT UNSIGNED',
            '-128,255,-32768,65535,-8388608,16777215,-2147483648,4294967295,-9223372036854775808,18446744073709551615',
            [-128, 255, -32768, 65535, -8388608, 16777215, -2147483648, 4294967295, PHP_INT_MIN, '18446744073709551615'],
        ];
        $large = str_repeat('9', 35) . '.' . str_repeat('8', 30);
        yield '定点数与浮点数' => [
            'a DECIMAL(65,30), b DECIMAL(5,5), c DECIMAL(9,0), d DECIMAL(19,9), e FLOAT, f DOUBLE, g INT UNSIGNED',
            "-{$large}, -0.00120, 0, 1234567890.000000001, -1.5, 2.25, 4294967295",
            ['-' . $large, '-0.00120', '0', '1234567890.000000001', -1.5, 2.25, 4294967295],
        ];
        yield '零日期和年份' => [
            'a YEAR, b YEAR, c DATE, d DATETIME(6), e TIMESTAMP(2) NULL, f INT UNSIGNED',
            "0,2155,'0000-00-00','0000-00-00 00:00:00','0000-00-00 00:00:00',4000000000",
            [0, 2155, '0000-00-00', '0000-00-00 00:00:00.000000', '0000-00-00 00:00:00.00', 4000000000],
        ];
        for ($fsp = 0; $fsp <= 6; ++$fsp) {
            $suffix = $fsp ? '.' . substr('123456', 0, $fsp) : '';
            $datetime = '2024-02-29 23:59:59' . $suffix;
            $time = '-123:45:56' . $suffix;
            $negative = $fsp ? '-00:00:00' . $suffix : '-00:00:01';
            yield "时间精度 {$fsp}" => [
                "a TIME({$fsp}), b DATETIME({$fsp}), c TIMESTAMP({$fsp}), d TIME({$fsp}), e DATE",
                "'{$time}', '{$datetime}', '{$datetime}', '{$negative}', '2024-02-29'",
                [$time, $datetime, $datetime, $negative, '2024-02-29'],
            ];
        }
        yield '多字节定长字符与二进制填充' => [
            'a CHAR(255), b VARCHAR(128), c BINARY(6), d VARBINARY(512), e VARCHAR(8), f BINARY(3)',
            "REPEAT('汉',110), REPEAT('🙂',90), X'AA0001', X'0001FF00', '', X'00'",
            [str_repeat('汉', 110), str_repeat('🙂', 90), "\xaa\0\x01\0\0\0", "\0\x01\xff\0", '', "\0\0\0"],
        ];
        yield '长短文本和二进制长度前缀' => [
            'a TINYTEXT, b TEXT, c MEDIUMTEXT, d LONGTEXT, e TINYBLOB, f BLOB, g MEDIUMBLOB, h LONGBLOB',
            "'甲', '', REPEAT('a',65536), '乙', X'00', X'FF', X'000102', X'0100'",
            ['甲', '', str_repeat('a', 65536), '乙', "\0", "\xff", "\0\x01\x02", "\x01\0"],
        ];
        $enum = "'" . implode("','", range(1, 256)) . "'";
        $set = "'" . implode("','", range(1, 64)) . "'";
        yield '枚举集合和位串' => [
            "a ENUM('a,b','b'), b SET('甲','乙','丙'), c ENUM({$enum}), d SET({$set}), e BIT(9), f BIT(64)",
            "'a,b', '丙,甲', '256', '1,32,64', b'100000001', 18446744073709551615",
            ['a,b', '甲,丙', '256', '1,32,64', 257, '18446744073709551615'],
        ];
        yield 'JSON 标量嵌套与大整数' => [
            'a JSON, b JSON, c JSON, d JSON, e JSON, f JSON, g JSON',
            "'null', 'true', '[\"a\",false,null,-1,65535,70000,4294967295,18446744073709551615]', '{}', '[]', '-1.25', '{\"a\":[1,{\"b\":\"汉\"}]}'",
            ['null', 'true', '["a",false,null,-1,65535,70000,4294967295,18446744073709551615]', '{}', '[]', '-1.25', '{"a":[1,{"b":"汉"}]}'],
        ];
        yield 'JSON 键转义和多层数组' => [
            'a JSON',
            "JSON_OBJECT(CONCAT('key', CHAR(34,92,10 USING utf8mb4)), JSON_ARRAY(JSON_ARRAY(1,NULL),JSON_ARRAY('中')))",
            [json_encode(["key\"\\\n" => [[1, null], ['中']]], JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR)],
        ];
        yield 'JSON 定点数与时间' => [
            'a JSON',
            "JSON_ARRAY(CAST(123.450 AS DECIMAL(9,3)), CAST('2024-02-29' AS DATE),
                CAST('-12:34:56.001' AS TIME(3)), CAST('2024-01-02 03:04:05' AS DATETIME))",
            ['[123.450,"2024-02-29","-12:34:56.001000","2024-01-02 03:04:05.000000"]'],
        ];
        yield 'JSON 大容器与内联整数' => [
            'a JSON',
            "JSON_OBJECT('a',JSON_ARRAY(123456,REPEAT('x',70000),-765432))",
            ['{"a":[123456,"' . str_repeat('x', 70000) . '",-765432]}'],
        ];
        yield '空间字段' => [
            'a POINT, b INT',
            "ST_PointFromText('POINT(1 2)'), 9",
            [hex2bin('000000000101000000000000000000f03f0000000000000040'), 9],
        ];
    }

    /** 每组包含一行实际值和一行全 NULL，随后 UPDATE 和 DELETE 检查镜像边界。 */
    #[DataProvider('cases')]
    public function testFieldImages(
        string $columns, string $values, array $expected, bool $allowInvalidDates = false,
    ): void {
        $this->runInCoroutine(function () use ($columns, $values, $expected, $allowInvalidDates): void {
            $sql = new Connection($this->config);
            $table = 'fields_' . bin2hex(random_bytes(5));
            $sql->connect();
            try {
                $mode = $allowInvalidDates ? 'STRICT_TRANS_TABLES,ALLOW_INVALID_DATES' : 'STRICT_TRANS_TABLES';
                $sql->query("SET SESSION time_zone = '+00:00', sql_mode = '{$mode}'");
                $sql->query("CREATE TABLE {$table} (id INT PRIMARY KEY, {$columns}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
                $cdc = new MysqlCdc($this->config);
                $schema = SchemaRepository::fromCheckpoint($cdc->initialize())->getTable('cdc_test', $table);
                $nulls = array_fill(0, count($expected), null);
                $empty = implode(',', array_fill(0, count($expected), 'NULL'));
                $sql->query("INSERT INTO {$table} VALUES (1,{$values}),(2,{$empty})");
                $sql->query("UPDATE {$table} SET id=3 WHERE id=1");
                $sql->query("DELETE FROM {$table} WHERE id=3");

                $images = [];
                $decoder = null;
                foreach ($cdc->events() as $event) {
                    if ($event->type === EventType::TABLE_MAP) {
                        self::assertSame($table, $event->data->table);
                        $decoder = new RowDecoder($event->data, $schema);
                    } elseif (in_array($event->type, [EventType::WRITE_ROWS, EventType::UPDATE_ROWS, EventType::DELETE_ROWS], true)) {
                        self::assertNotNull($decoder);
                        foreach ($decoder->decode($event) as $row) {
                            $images[] = [$row->before, $row->after];
                        }
                        if ($event->type === EventType::DELETE_ROWS) {
                            break;
                        }
                    } elseif ($event->type === EventType::HEARTBEAT) {
                        self::fail('未读到完整的写入、更新和删除事件');
                    }
                }
                $before = [1, ...$expected];
                $after = [3, ...$expected];
                self::assertSame([[null, $before], [null, [2, ...$nulls]], [$before, $after], [$after, null]], $images);
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$table}");
                $sql->close();
            }
        });
    }
}
