<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class EventTest extends TestCase
{
    #[TestWith([true])]
    #[TestWith([false])]
    public function testFixedXidLengthPrecedesBodySelection(bool $crc): void
    {
        $decoder = new EventDecoder($crc ? Checksum::CRC32 : Checksum::NONE);
        foreach (DecodeMode::cases() as $mode) {
            $event = $decoder->decode(self::event(EventType::XID->value, pack('P', 42), $crc), $mode);
            self::assertSame($mode === DecodeMode::FULL, $event->data !== null);
            foreach ([0, 7, 9] as $length) {
                try {
                    $decoder->decode(self::event(EventType::XID->value, str_repeat('x', $length), $crc), $mode);
                    self::fail($mode->name);
                } catch (BinlogException $error) {
                    self::assertSame('XID 事件长度无效', $error->getMessage());
                }
            }
        }
    }

    private static function event(int $code, string $body, bool $crc = false): string
    {
        $raw = pack('VCVVVv', 123, $code, 12, 19 + strlen($body) + ($crc ? 4 : 0), 456, 1) . $body;
        return $crc ? $raw . pack('V', crc32($raw)) : $raw;
    }

    #[TestWith([0, '事件头不完整'])]
    #[TestWith([19, '事件长度不匹配'])]
    public function testRejectsInvalidHeader(int $length, string $message): void
    {
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage($message);
        (new EventDecoder(Checksum::NONE))->decode(str_repeat("\0", $length));
    }

    public function testDecodesHeaderAndPreservesUnknownTypeAndRawData(): void
    {
        $raw = self::event(200, 'abc', true);
        $event = (new EventDecoder(Checksum::CRC32))->decode($raw);
        self::assertSame(EventType::UNKNOWN, $event->type);
        self::assertSame(200, $event->typeCode);
        self::assertNull($event->data);
        self::assertSame(456, $event->nextPosition);
        self::assertSame(12, $event->serverId);
        self::assertSame($raw, $event->raw);
        self::assertSame(123, $event->timestamp);
        self::assertSame(1, $event->flags);
    }

    public function testUnsignedXidAndLongRowsQuery(): void
    {
        $decoder = new EventDecoder(Checksum::NONE);
        self::assertSame('18446744073709551615', $decoder->decode(self::event(16, str_repeat("\xff", 8)))->data->xid);
        $sql = 'INSERT INTO t VALUES (' . str_repeat('1,', 150) . '2)';
        self::assertSame($sql, $decoder->decode(self::event(29, chr(strlen($sql) & 255) . $sql))->data->sql);
    }

    public function testDdlDefaultsAreIndependentOfServerCollationAndPreviousQuery(): void
    {
        $decoder = new EventDecoder(Checksum::NONE);
        foreach ([[45, false], [255, true], [null, null]] as [$collation, $explicit]) {
            $vars = pack('Cvvv', 4, 45, 45, 46);
            if ($collation !== null) {
                $vars .= pack('CCCv', 16, (int) $explicit, 18, $collation);
            }
            $body = pack('VVCvv', 1, 0, 0, 0, strlen($vars)) . $vars . "\0CREATE TABLE t (ts TIMESTAMP)";
            $query = $decoder->decode(self::event(2, $body))->data;
            self::assertSame(46, $query->serverCollation);
            self::assertSame($collation, $query->utf8mb4Collation);
            self::assertSame($explicit, $query->explicitDefaultsForTimestamp);
        }
    }

    public function testCanalQueryStatusVariablesAreBoundedByTheStatusLength(): void
    {
        $db = 'test_db';
        $sql = 'CREATE TABLE `测试` (id int)';
        $vars = pack('CvvvCP', 4, 45, 45, 45, 1, 0x0102030405060708);
        $body = pack('VVCvv', 123, 5, strlen($db), 0, strlen($vars)) . $vars . $db . "\0" . $sql;
        $query = (new EventDecoder(Checksum::NONE))->decode(self::event(2, $body))->data;
        self::assertSame(123, $query->threadId);
        self::assertSame(5, $query->executionTime);
        self::assertSame($db, $query->database);
        self::assertSame($sql, $query->sql);
        self::assertSame($vars, $query->statusVariables);
        self::assertSame(0x0102030405060708, $query->sqlMode);
        self::assertSame([45, 45, 45], [$query->clientCharset, $query->connectionCollation, $query->serverCollation]);
    }

    public function testQueryWithNoDefaultDatabaseAndVariableLengthStatus(): void
    {
        $vars = "\x05\x03UTC\x0b\x02me\x01%\x0c\x02a\0b\0\x0d\x01\x02\x03\x11" . pack('P', 1234);
        $body = pack('VVCvv', 7, 0, 0, 0, strlen($vars)) . $vars . "\0CREATE DATABASE db";
        $query = (new EventDecoder(Checksum::NONE))->decode(self::event(2, $body))->data;
        self::assertSame('', $query->database);
        self::assertSame('CREATE DATABASE db', $query->sql);
        self::assertNull($query->sqlMode);
        self::assertSame(1234, $query->ddlXid);
    }

    public function testMultiByteColumnCountAndDistinctUpdateBitmaps(): void
    {
        $id = "\x01\x02\x03\x04\x05\x06";
        $count = "\xfc\x01\x01";
        $before = str_repeat("\xff", 33);
        $after = str_repeat("\x01", 33);
        $decoder = new EventDecoder(Checksum::NONE);
        $map = $decoder->decode(self::event(19, $id . "\x01\0\x01d\0\x01t\0" . $count
            . str_repeat("\x03", 257) . "\0" . $before . "\x01\x01\x00"))->data;
        self::assertSame(0x060504030201, $map->tableId);
        self::assertSame(257, $map->columnCount);
        self::assertSame($before, $map->nullableBitmap);
        self::assertSame("\x01\x01\x00", $map->optionalMetadata);
        $rows = $decoder->decode(self::event(31, $id . "\x01\0\x04\0ab" . $count . $before . $after . 'rows'))->data;
        self::assertSame($map->tableId, $rows->tableId);
        self::assertSame($map->columnCount, $rows->columnCount);
        self::assertSame('ab', $rows->extraData);
        self::assertSame($before, $rows->columnsBitmap);
        self::assertSame($after, $rows->afterBitmap);
        self::assertSame('rows', $rows->rowBytes);
    }

    public static function invalidBodies(): Generator
    {
        yield '格式描述' => [15, 'short'];
        yield '无轮转文件' => [4, pack('P', 4)];
        yield '空心跳' => [27, ''];
        yield '多余的停止事件内容' => [3, 'x'];
        yield 'XID 截断' => [16, '1234'];
        yield 'XID 过长' => [16, '123456789'];
        yield '匿名事务编号非零' => [34, str_repeat("\0", 17) . pack('P', 1)];
        yield 'GTID 逻辑时钟截断' => [33, str_repeat("\0", 17) . pack('P', 1) . "\x02"];
        yield '库名结束符' => [2, pack('VVCvv', 1, 0, 2, 0, 0) . 'dbxBEGIN'];
        yield '状态变量越界' => [2, pack('VVCvv', 1, 0, 2, 0, 2) . "\x01\x00db\0SELECT 12345678"];
        yield '未知状态变量' => [2, pack('VVCvv', 1, 0, 0, 0, 1) . "\xfa\0BEGIN"];
        yield '列元数据截断' => [19, str_repeat("\0", 8) . "\x01d\0\x01t\0\x01\x03\x03a"];
        yield '列数为 NULL' => [30, str_repeat("\0", 8) . "\x02\0\xfb"];
        yield '额外头过短' => [32, str_repeat("\0", 8) . "\x01\0"];
        yield '缺少更新后位图' => [31, str_repeat("\0", 8) . "\x02\0\x01\xff"];
        yield '缺少行数据' => [30, str_repeat("\0", 8) . "\x02\0\x01\xff"];
    }

    #[DataProvider('invalidBodies')]
    public function testRejectsInvalidBody(int $type, string $body): void
    {
        $this->expectException(BinlogException::class);
        (new EventDecoder(Checksum::CRC32))->decode(self::event($type, $body, true));
    }
}
