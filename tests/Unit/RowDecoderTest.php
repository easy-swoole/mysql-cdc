<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\RowDecoder;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\RowEvents;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class RowDecoderTest extends TestCase
{
    use RowEvents;

    private const DDL = "CREATE TABLE fields(
        a INT PRIMARY KEY, y YEAR, b INT UNSIGNED, c TINYINT, d DECIMAL(20,5), e FLOAT, f DOUBLE, g BIT(9),
        h BINARY(5), i CHAR(100), j VARBINARY(50), k ENUM('yes','no'), l SET('x','y','z'), m TEXT, n JSON,
        o DATETIME(3), p TIME(6), q TIMESTAMP(3), r DATE, s POINT, t INT AS (a+1), u INT AS (a+2) STORED,
        v INT INVISIBLE) DEFAULT CHARSET utf8mb4";

    #[TestWith(["\3\1\10"])]
    #[TestWith(["\2\3\10\2\77"])]
    #[TestWith(["\13\2\10\10"])]
    #[TestWith(["\12\3\10\1\10"])]
    public function testCollationsCannotReferToMissingColumns(string $optional): void
    {
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('元数据与列清单不匹配');
        new RowDecoder(self::map("\x0f\xfe\xfc", "\10\0\xf7\1\2", $optional)->data);
    }

    #[TestWith(["\3\1\10"])]
    #[TestWith(["\2\1\10"])]
    public function testCharacterMetadataWithoutColumnNames(string $optional): void
    {
        $map = self::map("\x0f", pack('v', 8), $optional)->data;
        foreach (['latin1_swedish_ci', 'ascii_general_ci', 'latin1_bin', 'binary'] as $collation) {
            $schema = new SchemaRepository();
            $schema->apply('d', "CREATE TABLE t(s VARCHAR(8) COLLATE {$collation})");
            try {
                new RowDecoder($map, $schema->getTable('d', 't'));
                self::assertSame('latin1_swedish_ci', $collation);
            } catch (BinlogException $error) {
                self::assertNotSame('latin1_swedish_ci', $collation);
                self::assertStringContainsString('排序规则', $error->getMessage());
            }
        }
    }

    #[TestWith(["\2\3\10\1\x3f\12\3\13\1\10"])]
    #[TestWith(["\3\2\10\x3f\13\2\13\10"])]
    public function testCharacterAndMemberOffsetsAreIndependent(string $optional): void
    {
        $schema = new SchemaRepository();
        $schema->apply('d', "CREATE TABLE t(a TEXT, b ENUM('x') CHARACTER SET ascii, c INT,
            d BLOB, e SET('a')) CHARACTER SET latin1");
        $map = self::map("\xfc\xfe\3\xfc\xfe", "\2\xf7\1\2\xf8\1", $optional)->data;
        new RowDecoder($map, $schema->getTable('d', 't'));
        $schema->apply('d', "ALTER TABLE t MODIFY e SET('a') CHARACTER SET ascii");
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('列 4 的排序规则');
        new RowDecoder($map, $schema->getTable('d', 't'));
    }

    #[TestWith(['CHAR(2)', "\xfe", "\xfe\10", "\xfe\2"])]
    #[TestWith(['BINARY(2)', "\xfe", "\xfe\2", "\xfe\3"])]
    #[TestWith(['VARBINARY(8)', "\x0f", "\10\0", "\11\0"])]
    #[TestWith(['VARCHAR(64)', "\x0f", "\0\1", "\xff\0"])]
    #[TestWith(['TEXT', "\xfc", "\2", "\3"])]
    #[TestWith(['MEDIUMBLOB', "\xfc", "\3", "\4"])]
    public function testPhysicalWidthWithoutOptionalMetadata(string $type, string $code, string $good, string $bad): void
    {
        $schema = new SchemaRepository();
        $schema->apply('d', "CREATE TABLE t(s {$type}) CHARACTER SET utf8mb4");
        $table = $schema->getTable('d', 't');
        new RowDecoder(self::map($code, $good)->data, $table);
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('字节宽度');
        new RowDecoder(self::map($code, $bad)->data, $table);
    }

    #[TestWith(['fields80-minimal', false])]
    #[TestWith(['fields80-minimal', true])]
    #[TestWith(['fields84-full', false])]
    #[TestWith(['fields84-full', true])]
    public function testRealRowImagesWithAndWithoutSchema(string $file, bool $supplySchema): void
    {
        $table = null;
        if ($supplySchema) {
            $repo = new SchemaRepository();
            $repo->apply('cdc_test', self::DDL);
            $table = $repo->getTable('cdc_test', 'fields');
        }
        $names = $supplySchema || $file === 'fields84-full';
        $before = [
            -2, 2024, 4000000000, -8, '-1234.56789', 1.5, 1.75, 257,
            "\x01\0\0\0\0", 'abc', "\x11\0", $names ? 'no' : 2, $names ? 'x,z' : 5, '中文',
            '{"a":12,"b":true,"d":123.450}', '2024-01-02 03:04:05.112', '-00:00:00.001000',
            '2024-01-02 03:04:05.876', '2024-11-02', hex2bin('000000000101000000000000000000f03f0000000000000040'),
            -1, 0, 9,
        ];
        $after = $before;
        $after[2] = 2;
        $decoder = new EventDecoder(Checksum::CRC32);
        $images = [];
        foreach (file(__DIR__ . "/../fixtures/binlog/{$file}.hex", FILE_IGNORE_NEW_LINES) as $line) {
            $event = $decoder->decode(hex2bin($line));
            if ($event->type === EventType::TABLE_MAP) {
                $rows = new RowDecoder($event->data, $table);
                continue;
            }
            foreach ($rows->decode($event) as $row) {
                $images[] = [$row->before, $row->after];
            }
        }
        self::assertSame([[null, $before], [$before, $after], [$after, null]], $images);
    }

    #[TestWith(["\x01\x03"])]
    #[TestWith(["\x03\x02"])]
    public function testStrictUpdateChecksBothColumnSetsBeforeReadingValues(string $bitmaps): void
    {
        $decoder = new RowDecoder(self::map("\x01\x01", '', "\x01\x01\x00")->data);
        $rows = self::rows($bitmaps . "\0", 2, 1, EventType::UPDATE_ROWS);
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('d.t 行镜像不完整');
        $decoder->decode($rows, false)->current();
    }

    public function testStrictUpdateAcceptsDifferentNullsInEachRow(): void
    {
        $decoder = new RowDecoder(self::map("\x01\x01", '', "\x01\x01\x00")->data);
        $rows = self::rows("\x03\x03\x01\x07\x02\x08\x03\x00\x09\x0a", 2, 1, EventType::UPDATE_ROWS);
        $changes = iterator_to_array($decoder->decode($rows, false));
        self::assertSame([null, 7], $changes[0]->before);
        self::assertSame([8, null], $changes[0]->after);
        self::assertSame([null, null], $changes[1]->before);
        self::assertSame([9, 10], $changes[1]->after);
    }

    public function testSparseUpdateUsesPresentColumnOrdinalForNulls(): void
    {
        $map = self::map(str_repeat("\x01", 10), '', "\x01\x02\x00\x00");
        $rows = self::rows(
            // 前镜像仅有第 0、2、9 列，后镜像只有第 1、9 列。两行的 NULL 位不同。
            "\x05\x02\x02\x02" . "\x02\xff\x09\x01\x0a" . "\x01\x04\x05\x02\x06",
            10, 1, EventType::UPDATE_ROWS,
        );
        $changes = iterator_to_array((new RowDecoder($map->data))->decode($rows));
        self::assertCount(2, $changes);
        self::assertSame([0 => -1, 2 => null, 9 => 9], $changes[0]->before);
        self::assertSame([1 => null, 9 => 10], $changes[0]->after);
        self::assertSame([0 => null, 2 => 4, 9 => 5], $changes[1]->before);
        self::assertSame([1 => 6, 9 => null], $changes[1]->after);
    }

    #[TestWith(['7fffffffffffffff', PHP_INT_MAX])]
    #[TestWith(['8000000000000000', '9223372036854775808'])]
    #[TestWith(['ffffffffffffffff', '18446744073709551615'])]
    public function testUnsignedBigintAndBit64UseSameBoundary(string $hex, int|string $value): void
    {
        $repo = new SchemaRepository();
        $repo->apply('d', 'CREATE TABLE t (a BIGINT UNSIGNED, b BIT(64))');
        $bytes = hex2bin($hex);
        $row = self::rows("\x03\x00" . strrev($bytes) . $bytes, 2);
        foreach (['', "\x01\x01\x80\x04\x04\x01a\x01b"] as $optional) {
            $map = self::map("\x08\x10", "\x00\x08", $optional);
            $decoder = new RowDecoder($map->data, $repo->getTable('d', 't'));
            self::assertSame([$value, $value], $decoder->decode($row)->current()->after);
        }
    }

    #[TestWith(['utf16', '00e9', 'é'])]
    #[TestWith(['utf16le', 'e900', 'é'])]
    #[TestWith(['ucs2', '00e9', 'é'])]
    #[TestWith(['utf32', '000000e9', 'é'])]
    #[TestWith(['utf16', 'd83dde00', '😀'])]
    #[TestWith(['ujis', 'c6fc', '日'])]
    #[TestWith(['koi8r', 'f1', 'Я'])]
    #[TestWith(['koi8u', 'b7', 'Ї'])]
    #[TestWith(['utf8', 'c3a9', 'é'])]
    #[TestWith(['utf8mb3', 'c3a9', 'é'])]
    #[TestWith(['utf8mb4', 'c3a9', 'é'])]
    public function testFullAndMinimalMembersUseHistoricalEncoding(string $charset, string $hex, string $label): void
    {
        $repo = new SchemaRepository();
        $repo->apply('d', "CREATE TABLE t (e ENUM('{$label}'), s SET(X'{$hex}')) CHARACTER SET {$charset}");
        if ($charset === 'utf8') {
            // 旧数据字典可保留 utf8_*，走快照加载路径，避免建表解析自动规范为 utf8mb3。
            $snapshot = $repo->snapshot('d');
            foreach ([0, 1] as $i) {
                $snapshot['tables']['t'][$i]['COLLATION_NAME'] = 'utf8_general_ci';
                $snapshot['tables']['t'][$i]['CHARACTER_SET_NAME'] = 'utf8';
            }
            $repo->load('d', $snapshot['tables'], $snapshot['metadata']);
        }
        $bytes = hex2bin($hex);
        $members = chr(strlen($bytes) + 2) . "\x01" . chr(strlen($bytes)) . $bytes;
        foreach (['', "\x06{$members}\x05{$members}"] as $optional) {
            $map = self::map("\xfe\xfe", "\xf7\x01\xf8\x01", $optional);
            $decoder = new RowDecoder($map->data, $repo->getTable('d', 't'));
            $row = $decoder->decode(self::rows("\x03\x00\x01\x01", 2))->current();
            self::assertSame([$label, $label], $row->after);
        }
    }

    #[TestWith(['utf16', 'e900'])]
    #[TestWith(['utf16le', '00e9'])]
    #[TestWith(['utf32', '0000e9'])]
    #[TestWith(['ucs2', '00'])]
    #[TestWith(['dec8', 'e9'])]
    public function testInvalidOrUnsupportedMemberBytesFailClosed(string $charset, string $hex): void
    {
        $repo = new SchemaRepository();
        $repo->apply('d', "CREATE TABLE t (s SET('é')) CHARACTER SET {$charset}");
        $bytes = hex2bin($hex);
        $optional = "\x05" . chr(2 + strlen($bytes)) . "\x01" . chr(strlen($bytes)) . $bytes;
        $map = self::map("\xfe", "\xf8\x01", $optional);
        $this->expectException(BinlogException::class);
        new RowDecoder($map->data, $repo->getTable('d', 't'));
    }

    public function testLatin1MembersDecodeToHistoricalUtf8Names(): void
    {
        $repo = new SchemaRepository();
        $repo->apply('d', "CREATE TABLE t (e ENUM('é','ö'), s SET('é','ö')) CHARACTER SET latin1");
        $members = "\x05\x02\x01\xe9\x01\xf6";
        foreach (['', "\x06{$members}\x05{$members}"] as $optional) {
            $map = self::map("\xfe\xfe", "\xf7\x01\xf8\x01", $optional);
            $decoder = new RowDecoder($map->data, $repo->getTable('d', 't'));
            $values = $decoder->decode(self::rows("\x03\x00\x01\x03", 2))->current()->after;
            self::assertSame(['é', 'é,ö'], $values);
            self::assertSame('c3a9', bin2hex($values[0]));
        }
    }

    #[TestWith(["'é','ö'", "\x02\x01\xf6\x01\xe9"])]
    #[TestWith(["'é','ö'", "\x02\x02\xc3\xa9\x01\xf6"])]
    #[TestWith(["'é'", "\x01\x02\xc3\xa9"])]
    public function testLatin1MembersMustMatchAfterConversion(string $definition, string $wire): void
    {
        $repo = new SchemaRepository();
        $repo->apply('d', "CREATE TABLE t (e ENUM({$definition}) CHARACTER SET latin1)");
        $map = self::map("\xfe", "\xf7\x01", "\x06" . chr(strlen($wire)) . $wire);
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('ENUM/SET');
        new RowDecoder($map->data, $repo->getTable('d', 't'));
    }

    public function testSignednessMayComeFromHistoricalTable(): void
    {
        $repo = new SchemaRepository();
        $repo->apply('d', 'CREATE TABLE t (n INT UNSIGNED)');
        $map = self::map("\x03");
        $rows = self::rows("\x01\x00\xff\xff\xff\xff");
        $decoder = new RowDecoder($map->data, $repo->getTable('d', 't'));
        self::assertSame([4294967295], $decoder->decode($rows)->current()->after);
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('缺少整数符号');
        (new RowDecoder($map->data))->decode($rows)->current();
    }

    public static function mismatchedSchema(): Generator
    {
        yield '列数' => ['x INT, y INT', '列数'];
        yield '列名' => ['other INT', '名称'];
        yield '列类型' => ['x SMALLINT', '类型'];
        yield '符号位' => ['x INT UNSIGNED', '符号'];
    }

    #[DataProvider('mismatchedSchema')]
    public function testMismatchedSchemaIsRejected(string $definition, string $reason): void
    {
        $repo = new SchemaRepository();
        $repo->apply('d', "CREATE TABLE t ({$definition})");
        $map = self::map("\x03", '', "\x01\x01\0\x04\x02\x01x");
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage($reason);
        new RowDecoder($map->data, $repo->getTable('d', 't'));
    }

    public static function corruptValues(): Generator
    {
        yield '未知类型' => ["\x80", '', '', "\x01\x00x"];
        yield '类型元数据截断' => ["\xf6", "\x08", '', "\x01\x00x"];
        yield '错误精度' => ["\x13", "\x07", '', "\x01\x00x"];
        yield '元数据尾部' => ["\x0a", "\x00", '', "\x01\x00x"];
        yield '可选元数据截断' => ["\x03", '', "\x01\x02a", "\x01\x00x"];
        yield '符号位图截断' => ["\x03", '', "\x01\x00", "\x01\x00x"];
        yield '错误的表 ID' => ["\x0a", '', '', "\x01\x00\0\0\0", 2];
        yield '列位图为空' => ["\x0a", '', '', "\x00\x00"];
        yield '缺少行值' => ["\x0a", '', '', "\x01\x00\x00"];
        yield '长度超出声明' => ["\x0f", "\x01\x00", '', "\x01\x00\x02ab"];
        yield '非法定点数组' => ["\xf6", "\x02\x00", '', "\x01\x00\xff"];
        yield 'JSON 空值偏移' => ["\xf5", "\x04", '', "\x01\0" . pack('V', 8) . "\x02\x01\0\x07\0\x0c\0\0"];
        yield 'JSON 非法标量' => ["\xf5", "\x04", '', "\x01\0" . pack('V', 2) . "\x04\x03"];
        yield 'JSON 截断' => ["\xf5", "\x04", '', "\x01\0" . pack('V', 3) . "\x0c\x04x"];
    }

    #[DataProvider('corruptValues')]
    public function testMalformedRowIsRejected(string $types, string $meta, string $optional, string $bytes, int $id = 1): void
    {
        $this->expectException(BinlogException::class);
        $decoder = new RowDecoder(self::map($types, $meta, $optional)->data);
        iterator_to_array($decoder->decode(self::rows($bytes, 1, $id)));
    }
}
