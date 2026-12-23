<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\AbstractInterface\EventDataInterface;
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class BinlogStreamTest extends TestCase
{
    private static function packets(string $file): array
    {
        return array_map('hex2bin', file(__DIR__ . "/../fixtures/binlog/{$file}.hex", FILE_IGNORE_NEW_LINES));
    }

    #[TestWith(['mysql80-crc32', '8.0.46', Checksum::CRC32, EventType::ANONYMOUS_GTID, 157])]
    #[TestWith(['mysql84-gtid-crc32', '8.4.13', Checksum::CRC32, EventType::GTID, 198])]
    #[TestWith(['mysql84-none', '8.4.13', Checksum::NONE, EventType::ANONYMOUS_GTID, 154])]
    public function testReplayFromMiddleOfLogThroughRotation(
        string $file, string $version, Checksum $checksum, EventType $gtidType, int $start
    ): void {
        $decoder = new EventDecoder($checksum);
        $packets = self::packets($file);
        $events = array_map($decoder->decode(...), $packets);
        self::assertSame($packets, array_column($events, 'raw'));
        self::assertContainsOnlyInstancesOf(EventDataInterface::class, array_filter(array_column($events, 'data')));
        self::assertSame([
            EventType::ROTATE, EventType::FORMAT_DESCRIPTION, $gtidType, EventType::QUERY,
            $gtidType, EventType::QUERY, EventType::TABLE_MAP, EventType::WRITE_ROWS, EventType::XID,
            $gtidType, EventType::QUERY, EventType::ROTATE, EventType::ROTATE,
            EventType::FORMAT_DESCRIPTION, EventType::PREVIOUS_GTIDS, EventType::HEARTBEAT,
        ], array_column($events, 'type'));
        self::assertSame('binlog.000002', $events[0]->data->file);
        self::assertSame($start, $events[0]->data->position);
        self::assertSame(0, $events[1]->nextPosition);
        self::assertSame($version, $events[1]->data->serverVersion);
        self::assertSame(13, $events[1]->data->postHeaderLengths[EventType::QUERY->value]);
        self::assertSame($checksum, $events[1]->checksum);
        self::assertSame($gtidType === EventType::GTID ? 7 : 0, $events[2]->data->gno);
        self::assertSame(1, $events[2]->data->sequenceNumber);
        self::assertSame('cdc_test', $events[3]->data->database);
        self::assertSame('CREATE TABLE probe (id INT PRIMARY KEY, s VARCHAR(30))', $events[3]->data->sql);
        self::assertSame('BEGIN', $events[5]->data->sql);
        $map = $events[6]->data;
        self::assertSame('cdc_test', $map->database);
        self::assertSame('probe', $map->table);
        self::assertSame("\x03\x0f", $map->columnTypes);
        self::assertSame("\x78\0", $map->metadata);
        self::assertSame("\x02", $map->nullableBitmap);
        self::assertSame($map->tableId, $events[7]->data->tableId);
        self::assertSame("\0\x01\0\0\0\x03abc", $events[7]->data->rowBytes);
        self::assertGreaterThan(0, $events[8]->data->xid);
        self::assertSame(4, $events[11]->data->position);
        self::assertSame('binlog.000003', $events[11]->data->file);
        self::assertEquals($events[11]->data, $events[12]->data);
        self::assertSame($version, $events[13]->data->serverVersion);
        self::assertSame('binlog.000003', $events[15]->data->file);
        self::assertSame($checksum, $events[15]->checksum);
    }

    public function testFormatChangesChecksumOnlyAfterValidation(): void
    {
        $decoder = new EventDecoder(Checksum::NONE);
        $none = self::packets('mysql84-none');
        $crc = self::packets('mysql84-gtid-crc32');
        $corrupt = $crc[1];
        $corrupt[22] = 'x';
        try {
            $decoder->decode($corrupt);
            self::fail('损坏的格式描述不能改变校验算法');
        } catch (BinlogException $error) {
            self::assertStringContainsString('CRC32', $error->getMessage());
        }
        self::assertSame('BEGIN', $decoder->decode($none[5])->data->sql);
        // 文件仍在使用时，CRC 以清除标记后的头部计算，raw 必须保留原始字节。
        $crc[1][17] = "\x01";
        self::assertSame($crc[1], $decoder->decode($crc[1])->raw);
        self::assertSame('BEGIN', $decoder->decode($crc[5])->data->sql);
        $decoder->decode($none[1]);
        self::assertSame('BEGIN', $decoder->decode($none[5])->data->sql);
    }

    #[TestWith([19, 3, '格式或公共头长度'])]
    #[TestWith([75, 18, '格式或公共头长度'])]
    #[TestWith([77, 12, '事件头长度'])]
    #[TestWith([-5, 9, '校验算法'])]
    public function testRejectsUnsupportedFormatWithValidCrc(int $offset, int $value, string $reason): void
    {
        $raw = self::packets('mysql80-crc32')[1];
        $raw[$offset] = chr($value);
        $covered = substr($raw, 0, -4);
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage($reason);
        (new EventDecoder(Checksum::CRC32))->decode($covered . pack('V', crc32($covered)));
    }

    #[TestWith([0])]
    #[TestWith([3])]
    #[TestWith([7])]
    #[TestWith([15])]
    public function testCorruptEventCannotBeDelivered(int $index): void
    {
        $raw = self::packets('mysql80-crc32')[$index];
        $raw[19] = chr(ord($raw[19]) ^ 1);
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('CRC32');
        (new EventDecoder(Checksum::CRC32))->decode($raw);
    }
}
