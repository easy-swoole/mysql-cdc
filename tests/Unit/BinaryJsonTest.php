<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Field\BinaryJson;
use EasySwoole\MysqlCdc\Binlog\RowDecoder;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Tests\Support\RowEvents;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class BinaryJsonTest extends TestCase
{
    use RowEvents;

    /** Maxwell ColumnDefTest.TestJSON，内联 INT16。 */
    public function testMaxwellObject(): void
    {
        self::assertSame('{"id":3}', BinaryJson::decode(hex2bin('0001000d000b0002000503006964')));
    }

    /** Canal JsonConversion_Json_ValueTest。外层四字节偏移，内层两字节偏移并保留空隙。 */
    public function testCanalLargeArrayOfNestedArrays(): void
    {
        $count = 3000;
        $header = 8 + 5 * $count;
        $slots = $values = '';
        $expected = [];
        for ($i = 0; $i < $count; ++$i) {
            $value = "s{$i}";
            $expected[] = [$value];
            $slots .= pack('CV', 2, $header + strlen($values));
            $values .= pack('vvCvC', 1, 14, 12, 7, strlen($value)) . str_pad($value, 6, "\0");
        }
        $json = "\x03" . pack('VV', $count, $header + strlen($values)) . $slots . $values;
        self::assertSame(json_encode($expected, JSON_THROW_ON_ERROR), BinaryJson::decode($json));
    }

    public function testOffsetsAfterInPlaceUpdate(): void
    {
        // 两个字符串按相反的物理顺序存放，中间有三个未使用字节。
        $array = "\x02" . pack('vvCvCv', 2, 17, 12, 15, 12, 10) . "\x01b\0\0\0\x01a";
        self::assertSame('["a","b"]', BinaryJson::decode($array));
        self::assertSame('"base64:type253:AP8="', BinaryJson::decode("\x0f\xfd\x02\0\xff"));
    }

    #[TestWith(['', 'Maxwell 空 JSON 不等同于日志中的 JSON null'])]
    #[TestWith(['00', 'Canal 空对象头'])]
    #[TestWith(['0100000000ffffffff', 'Canal 超出可用数据的长度'])]
    #[TestWith(['ff', '未知类型'])]
    #[TestWith(['040000', '根节点尾部'])]
    #[TestWith(['0c8080808080', '无终止位'])]
    #[TestWith(['0001000b000b000100040000', '键越界'])]
    #[TestWith(['0202000e000c0a000c0b0003020100', '值重叠'])]
    #[TestWith(['0202000c000c0a000c0a000161', '共享同一偏移'])]
    public function testInvalidPayloadStopsRowDecoding(string $hex, string $reason): void
    {
        $decoder = new RowDecoder(self::map("\xf5", "\x04")->data);
        $bytes = hex2bin($hex);
        try {
            $decoder->decode(self::rows("\x01\0" . pack('V', strlen($bytes)) . $bytes))->current();
            self::fail($reason);
        } catch (BinlogException $error) {
            self::assertStringContainsString('d.t 列 0 解码失败', $error->getMessage(), $reason);
        }
    }
}
