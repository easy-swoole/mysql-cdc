<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use Generator;

/**
 * S48、S49。与 DDL 样本使用相同上游提交，来源和适配规则见 RFC。
 * 每组为列定义、写入表达式、按物理顺序得到的 PHP 值。可选的第四项允许不完整日期。
 * 主键和全 NULL 行由测试添加。
 */
final class FieldCases
{
    public static function upstream(): Generator
    {
        yield 'Maxwell/ColumnDefTest/integer' => [
            'a TINYINT UNSIGNED, b SMALLINT UNSIGNED, c MEDIUMINT UNSIGNED, d INT UNSIGNED, e BIGINT UNSIGNED,
             f TINYINT, g SMALLINT, h MEDIUMINT, i INT, j BIGINT',
            '246,65526,16777206,4294967286,18446744073709551606,-5,-5,-5,-5,-5',
            [246, 65526, 16777206, 4294967286, '18446744073709551606', -5, -5, -5, -5, -5],
        ];
        yield 'Maxwell/ColumnDefTest/text' => [
            'a VARCHAR(16) CHARACTER SET utf8mb3, b VARCHAR(4), c CHAR(4) CHARACTER SET ascii,
             d CHAR(4) CHARACTER SET latin1, e TEXT CHARACTER SET latin1',
            "'He∆˚ß∆','😁',X'7e7e7e7e',X'80808080',X'a9a9a9a9'",
            ['He∆˚ß∆', '😁', str_repeat(chr(126), 4), str_repeat("\x80", 4), str_repeat("\xa9", 4)],
        ];
        yield 'Maxwell/ColumnDefTest/float' => [
            'a FLOAT, b DOUBLE, c DOUBLE, d DOUBLE, e JSON',
            "1.2,1.7976931348623157e308,1.2345678901234567e0,1e-300,'1.2345678901234567'",
            [unpack('g', pack('g', 1.2))[1], PHP_FLOAT_MAX, 1.2345678901234567, 1e-300, '1.2345678901234567'],
        ];
        yield 'Maxwell/ColumnDefTest/temporal' => [
            'a TIME(3), b TIME(6), c DATE, d DATETIME(6), e TIMESTAMP(6) NULL, f TIMESTAMP(3) NULL',
            "'19:19:19.001','19:19:19.000001','1979-10-01','1979-10-01 19:19:19.100000',
             '1979-10-01 19:19:19.000123','1979-10-01 19:19:19'",
            ['19:19:19.001', '19:19:19.000001', '1979-10-01', '1979-10-01 19:19:19.100000',
                '1979-10-01 19:19:19.000123', '1979-10-01 19:19:19.000'],
        ];
        yield 'Maxwell/test_bignum' => ['v BIGINT UNSIGNED', '18446744073709551615', ['18446744073709551615']];
        yield 'Maxwell/test_bit' => [
            'a BIT(64), b BIT(64), c BIT(64), d BIT(64), e BIT(64), f BIT(8), g BIT(16), h BIT(24), i BIT, j BIT',
            "b'00011',63,409832983,18446744073709551615,5461,3,13929,b'111000111000111001010110',0,1",
            [3, 63, 409832983, '18446744073709551615', 5461, 3, 13929, 14913110, 0, 1],
        ];
        yield 'Maxwell/test_enum' => [
            "a ENUM('foo','bar','baz'), b ENUM('foo','bar','baz'), c ENUM('foo','bar','baz')",
            "'bar','baz','foo'", ['bar', 'baz', 'foo'],
        ];
        yield 'Maxwell/test_set' => [
            "a SET('foo','bar','baz'), b SET('foo','bar','baz'), c SET('foo','bar','baz'), d SET('foo','bar','baz')",
            "'bar,baz','baz,foo','foo',''", ['bar,baz', 'foo,baz', 'foo', ''],
        ];
        yield 'Maxwell/test_blob' => [
            'a BLOB, b BINARY(10), c VARBINARY(10), d BINARY(4), e VARBINARY(4)',
            "X'00010203',X'00010203',X'00010203',X'',X'00000000'",
            ["\0\1\2\3", "\0\1\2\3" . str_repeat("\0", 6), "\0\1\2\3", "\0\0\0\0", "\0\0\0\0"],
        ];
        yield 'Maxwell/test_charsets' => [
            'a VARCHAR(255) CHARACTER SET gbk, b VARCHAR(255) CHARACTER SET big5, c VARCHAR(255) CHARACTER SET ujis,
             d BINARY(4), e CHAR(2) CHARACTER SET utf8mb4, f BINARY(3)',
            "'乪','圖形碼','河',X'01','中',X'02'",
            [hex2bin('8165'), hex2bin('b9cfa7cebd58'), hex2bin('b2cf'), "\1\0\0\0", '中', "\2\0\0"],
        ];
        yield 'Maxwell/test_latin1' => ['textcol TEXT CHARACTER SET latin1', "'áááááááá'", [str_repeat("\xe1", 8)]];
        yield 'Maxwell/test_ucs2' => [
            'textcol TEXT CHARACTER SET ucs2', "'∆˚ø¨´˚∆ƒ¬ß∂µ≤˜π∑ˆ¨´øßå¬∂˚∆ƒ…¬å˚∆ß'",
            [hex2bin('220602da00f800a800b402da2206019200ac00df220200b5226402dc03c0221102c600a800b400f800df00e500ac220202da22060192202600ac00e502da220600df')],
        ];
        yield 'Maxwell/test_column_case' => ['bar_FIELD VARCHAR(255)', "'bar'", ['bar']];
        yield 'Maxwell/test_case_insensitive' => ['BAR_FIELD VARCHAR(255)', "'bar'", ['bar']];
        yield 'Maxwell/test_time' => [
            'a TIME(6), b TIME(3), c DATETIME(6), d DATETIME(3), e TIMESTAMP(4) NULL,
             f DATETIME(6), g DATETIME(6), h DATETIME(6)',
            "'12:23:33.123456','12:23:33.345','2012-01-01 22:32:34.222222','2012-01-01 22:32:34.123',
             '2012-01-01 22:32:34.1234','0001-01-01 00-00-00','2000-01-01 01:00:00.999999','1950-01-01 01:00:00.999999'",
            ['12:23:33.123456', '12:23:33.345', '2012-01-01 22:32:34.222222', '2012-01-01 22:32:34.123',
                '2012-01-01 22:32:34.1234', '0001-01-01 00:00:00.000000', '2000-01-01 01:00:00.999999', '1950-01-01 01:00:00.999999'],
        ];
        yield 'Maxwell/test_invalid_time' => [
            'a TIME(6), b TIME(3), c DATETIME(6), d DATETIME(3), e TIMESTAMP(4) NULL, f DATETIME, g DATE, h DATETIME',
            "0,0,0,0,0,0,0,'1970-01-01 00:00:00'",
            ['00:00:00.000000', '00:00:00.000', '0000-00-00 00:00:00.000000', '0000-00-00 00:00:00.000',
                '0000-00-00 00:00:00.0000', '0000-00-00 00:00:00', '0000-00-00', '1970-01-01 00:00:00'],
        ];
        yield 'Maxwell/test_zero_created_at' => [
            'a DATETIME DEFAULT 0, b DATETIME, c DATE', "DEFAULT,'0003-00-00 00:00:01','2024-02-31'",
            ['0000-00-00 00:00:00', '0003-00-00 00:00:01', '2024-02-31'], true,
        ];
        yield 'Maxwell/test_json' => [
            'j JSON, i INT', "'{\"foo\":\"bar\",\"baz\":[1,2,3,{\"hello\":\"inside an array\"}],\"bar\":123.4321}',0",
            ['{"bar":123.4321,"baz":[1,2,3,{"hello":"inside an array"}],"foo":"bar"}', 0],
        ];
        $point = pack('CVee', 1, 1, 1, 1);
        $line = pack('CVV', 1, 2, 4) . pack('e*', 0, 1, 1, 2, 2, 3, 3, 4);
        yield 'Maxwell/test_gis' => [
            'a GEOMETRY, b GEOMETRY, c POINT, d INT',
            "POINT(3,2),ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 1,1 2,2 3,3 4))'),
             ST_GeomFromText('POINT(1 1)',4326),9",
            [pack('VCVee', 0, 1, 1, 3, 2), pack('VCVV', 0, 1, 7, 2) . $point . $line, pack('V', 4326) . $point, 9],
        ];
        yield 'Canal/JsonConversion/testJsonKeyContainsSpecialCharacter' => [
            'v JSON', "JSON_OBJECT('internal_uri_rewrite',JSON_OBJECT(CONCAT('(.*)(/[^/]+',CHAR(92 USING utf8mb4),
                '.(mp|MP)4)$'),'$1/mp4$2'))",
            ['{"internal_uri_rewrite":{"(.*)(/[^/]+\\\\.(mp|MP)4)$":"$1/mp4$2"}}'],
        ];
    }

    /** 批量建列，避免为每组精度单独建表和启动复制连接。 */
    public static function boundaries(): Generator
    {
        $types = $values = $expected = [];
        for ($p = 1; $p <= 65; ++$p) {
            for ($s = 0; $s <= min(30, $p); ++$s) {
                $whole = $p === $s ? '0' : str_repeat('9', $p - $s);
                $suffix = $s ? '.' . str_repeat('8', $s) : '';
                foreach ([$whole . $suffix, '-' . $whole . $suffix, '0' . ($s ? '.' . str_repeat('0', $s) : '')] as $v) {
                    $types[] = 'v' . count($types) . " DECIMAL({$p},{$s})";
                    $values[] = "'{$v}'";
                    $expected[] = $v;
                }
            }
            if (count($types) >= 180 || $p === 65) {
                yield "DECIMAL/至{$p}" => [implode(',', $types), implode(',', $values), $expected];
                $types = $values = $expected = [];
            }
        }
        for ($width = 1; $width <= 64; ++$width) {
            $types[] = "b{$width} BIT({$width})";
            $values[] = "b'" . str_repeat('1', $width) . "'";
            $expected[] = $width === 64 ? '18446744073709551615' : PHP_INT_MAX >> (63 - $width);
        }
        yield 'BIT/1至64' => [implode(',', $types), implode(',', $values), $expected];

        foreach ([254, 255, 256, 257] as $length) {
            $data = str_repeat('x', $length - 1) . "\0";
            $sql = "CONCAT(REPEAT('x'," . ($length - 1) . "),CHAR(0))";
            yield "长度前缀/{$length}" => [
                "a VARCHAR({$length}) CHARACTER SET latin1, b VARBINARY({$length}), c INT",
                "{$sql},{$sql},7", [$data, $data, 7],
            ];
        }
        foreach ([255, 256, 65535, 65536] as $length) {
            $data = str_repeat('z', $length);
            yield "大字段/{$length}" => [
                'a MEDIUMTEXT, b MEDIUMBLOB, c INT', "REPEAT('z',{$length}),REPEAT('z',{$length}),8", [$data, $data, 8],
            ];
        }
        foreach ([255, 256] as $count) {
            $members = implode("','", range(1, $count));
            yield "ENUM/{$count}" => ["v ENUM('{$members}')", (string) $count, [(string) $count]];
        }
        foreach ([8, 9, 16, 17, 24, 25, 32, 33, 64] as $count) {
            $members = implode("','", range(1, $count));
            yield "SET/{$count}" => ["v SET('{$members}')", "'{$count},1'", ["1,{$count}"]];
        }
        $wide = range(1, 256);
        yield '宽表/257' => [
            implode(',', array_map(static fn(int $i) => "v{$i} INT", $wide)),
            implode(',', array_map(static fn(int $i) => $i % 3 ? $i : 'NULL', $wide)),
            array_map(static fn(int $i) => $i % 3 ? $i : null, $wide),
        ];
        $nested = array_map(static fn(int $i) => ["s{$i}"], range(0, 2999));
        $json = json_encode($nested, JSON_THROW_ON_ERROR);
        yield 'Canal/JsonConversion/testLargeArrayOfNestedArrays' => ['a JSON', "'{$json}'", [$json]];
        yield '时间/极值' => [
            'a TIME(6), b TIME(6), c TIME(6), d TIMESTAMP NULL, e TIMESTAMP NULL, f DATETIME(6), g DATE',
            "'-838:59:59','838:59:59','-00:00:00.000001','1970-01-01 00:00:01','2038-01-19 03:14:07',
             '9999-12-31 23:59:59.999999','1000-01-01'",
            ['-838:59:59.000000', '838:59:59.000000', '-00:00:00.000001', '1970-01-01 00:00:01',
                '2038-01-19 03:14:07', '9999-12-31 23:59:59.999999', '1000-01-01'],
        ];
    }
}
