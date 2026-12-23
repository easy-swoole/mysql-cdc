<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Field\JsonContainer;
use EasySwoole\MysqlCdc\Binlog\Field\JsonDiff;
use EasySwoole\MysqlCdc\Binlog\RowDecoder;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Tests\Support\RowEvents;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class PartialJsonTest extends TestCase
{
    use RowEvents;

    private const ARRAY_13 = "\2\2\0\x0a\0\5\1\0\5\3\0";

    private static function bytes(string $data): string
    {
        return pack('V', strlen($data)) . $data;
    }

    private static function op(int $op, string $path, ?string $value = null): string
    {
        return chr($op) . self::length(strlen($path)) . $path
            . ($value === null ? '' : self::length(strlen($value)) . $value);
    }

    private static function decode(string $row, int $columns = 1): array
    {
        $decoder = new RowDecoder(self::map(str_repeat("\xf5", $columns), str_repeat("\4", $columns))->data);
        return iterator_to_array($decoder->decode(self::rows($row, $columns, type: EventType::PARTIAL_UPDATE_ROWS)));
    }

    public function testEachRowHasItsOwnOptionsAndOriginalImage(): void
    {
        $before = "\0" . self::bytes(self::ARRAY_13);
        $diff = self::op(1, '$[1]', "\5\2\0") . self::op(2, '$[0]');
        $rows = self::decode("\1\1" . $before . "\1\1\0" . self::bytes($diff)
            . $before . "\0\0" . self::bytes("\4\0") . $before . "\1\0\1");
        self::assertSame(['[1,3]'], $rows[0]->before);
        self::assertSame(['[2,3]'], $rows[0]->after);
        self::assertSame(['null'], $rows[1]->after);
        self::assertSame([null], $rows[2]->after);
    }

    public function testSparseNinthJsonColumnAndLastRelativePath(): void
    {
        $rows = self::decode("\0\1\0\1\0" . self::bytes(self::ARRAY_13) . "\1\0\1\0"
            . self::bytes(self::op(0, '$[last-1]', "\x0a" . str_repeat("\xff", 8))), 9);
        self::assertSame([8 => '[18446744073709551615,3]'], $rows[0]->after);
    }

    #[TestWith([1, '$[last-5]', '[7,1,2]'])]
    #[TestWith([1, '$[5]', '[1,2,7]'])]
    #[TestWith([1, '$[-1]'])]
    #[TestWith([1, '$[last-5][0]'])]
    #[TestWith([0, '$[last-5]'])]
    #[TestWith([0, '$[5]'])]
    #[TestWith([2, '$[last-5]'])]
    #[TestWith([2, '$[5]'])]
    public function testOnlyArrayInsertCanUseOutOfRangePosition(int $op, string $path, ?string $expected = null): void
    {
        if ($expected === null) {
            $this->expectException(BinlogException::class);
        }
        $root = new JsonContainer(false, ['1', '2']);
        self::assertSame($expected, JsonDiff::apply($root, self::op($op, $path, $op === 2 ? null : "\5\7\0")));
    }

    public function testObjectKeysAndNestedContainersRetainTypes(): void
    {
        $root = new JsonContainer(true, ['0' => '{}', 'a.b' => new JsonContainer(false, ['0']),
            'k"v' => '1', 'x' => '123.450']);
        $diff = self::op(0, '$."a.b"[last]', "\0\0\0\4\0") . self::op(2, '$."k\"v"')
            . self::op(1, '$.新', "\2\0\0\4\0") . self::op(0, '$."0"', "\4\0");
        self::assertSame('{"0":null,"x":123.450,"a.b":[{}],"新":[]}', JsonDiff::apply($root, $diff));
    }

    #[TestWith(['missing'])]
    #[TestWith(['null'])]
    #[TestWith(['options'])]
    #[TestWith(['truncated'])]
    #[TestWith(['path'])]
    #[TestWith(['opcode'])]
    #[TestWith(['nullAfter'])]
    public function testCannotInventOldJsonOrApplyBrokenDiff(string $fault): void
    {
        $old = match ($fault) {
            'missing' => "\0\1",
            'null' => "\1\1\1",
            default => "\1\1\0" . self::bytes(self::ARRAY_13),
        };
        $bytes = match ($fault) {
            'options' => "\2",
            'nullAfter' => "\1\1\1",
            'truncated' => "\1\1\0" . self::bytes("\0\3$"),
            'opcode' => "\1\1\0" . self::bytes("\x03"),
            default => "\1\1\0" . self::bytes(self::op(2, '$[9]')),
        };
        $this->expectException(BinlogException::class);
        self::decode($old . $bytes);
    }

    public function testMixedDocumentsDeferOnlyTheBeforeImageAndResetEveryRow(): void
    {
        $array = self::bytes(self::ARRAY_13);
        $jsonNull = self::bytes("\4\0");
        $remove = self::bytes(self::op(2, '$[0]'));
        $rows = self::decode("\3\3\0" . $array . $array . "\1\2\0" . $jsonNull . $remove
            . "\2" . $array . "\1\1\2" . $remove
            . "\0" . $jsonNull . $array . "\0\1" . $array, 2);
        self::assertSame(['[1,3]', '[1,3]'], $rows[0]->before);
        self::assertSame(['null', '[3]'], $rows[0]->after);
        self::assertSame(['[1,3]', null], $rows[1]->before);
        self::assertSame(['[3]', null], $rows[1]->after);
        self::assertSame(['null', '[1,3]'], $rows[2]->before);
        self::assertSame([null, '[1,3]'], $rows[2]->after);
    }
}
