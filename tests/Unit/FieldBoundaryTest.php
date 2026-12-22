<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\RowDecoder;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\RowEvents;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class FieldBoundaryTest extends TestCase
{
    use RowEvents;

    /** 每个值后放一个不同的 YEAR，检出多读、少读以及跨行错位。 */
    private static function verify(string $type, string $meta, array $samples, ?string $definition = null): void
    {
        $schema = null;
        if ($definition !== null) {
            $repo = new SchemaRepository();
            $repo->apply('d', "CREATE TABLE t (v {$definition}, marker YEAR)");
            $schema = $repo->getTable('d', 't');
        }
        $decoder = new RowDecoder(self::map($type . "\x0d", $meta)->data, $schema);
        $bytes = "\x03";
        $expected = [];
        foreach ($samples as $i => [$wire, $value]) {
            $bytes .= ($value === null ? "\x01" : "\0") . $wire . chr(100 + $i);
            $expected[] = [$value, 2000 + $i];
        }
        $changes = iterator_to_array($decoder->decode(self::rows($bytes, 2), false));
        self::assertSame($expected, array_column($changes, 'after'), $definition ?? bin2hex($meta));
    }

    public static function precisions(): Generator
    {
        for ($p = 1; $p <= 65; ++$p) {
            yield "DECIMAL({$p},s)" => [$p];
        }
    }

    /** 按十进制分组的最大值生成字节，不调用被测的宽度公式。 */
    private static function nines(int $digits): string
    {
        $bytes = ltrim(pack('N', 10 ** $digits - 1), "\0");
        // 最大值的高位不能占用符号位，七位十进制数也需要四字节。
        return $bytes !== '' && ord($bytes[0]) >= 128 ? "\0" . $bytes : $bytes;
    }

    #[DataProvider('precisions')]
    public function testDecimal(int $precision): void
    {
        for ($scale = 0; $scale <= min($precision, 30); ++$scale) {
            $integer = $precision - $scale;
            $bytes = self::nines($integer % 9)
                . str_repeat(self::nines(9), intdiv($integer, 9) + intdiv($scale, 9)) . self::nines($scale % 9);
            $bytes[0] = $bytes[0] | "\x80";
            $value = ($integer ? str_repeat('9', $integer) : '0') . ($scale ? '.' . str_repeat('9', $scale) : '');
            $zero = '0' . ($scale ? '.' . str_repeat('0', $scale) : '');
            self::verify("\xf6", pack('CC', $precision, $scale), [
                [$bytes, $value], [~$bytes, '-' . $value], ["\x80" . str_repeat("\0", strlen($bytes) - 1), $zero],
            ], "DECIMAL({$precision},{$scale})");
        }
    }

    #[TestWith(["\x01", 'TINYINT', 1])]
    #[TestWith(["\x02", 'SMALLINT', 2])]
    #[TestWith(["\x09", 'MEDIUMINT', 3])]
    #[TestWith(["\x03", 'INT', 4])]
    #[TestWith(["\x08", 'BIGINT', 8])]
    public function testSignedAndUnsigned(string $type, string $sql, int $bytes): void
    {
        $sign = str_repeat("\0", $bytes - 1) . "\x80";
        $ones = str_repeat("\xff", $bytes);
        $max = PHP_INT_MAX >> (64 - 8 * $bytes);
        $common = [[str_repeat("\0", $bytes), 0], [chr(5) . str_repeat("\0", $bytes - 1), 5]];
        self::verify($type, '', [...$common, [$sign, -$max - 1], [~$sign, $max], [$ones, -1]], $sql);
        self::verify($type, '', [...$common,
            [$sign, $bytes === 8 ? '9223372036854775808' : $max + 1],
            [$ones, $bytes === 8 ? '18446744073709551615' : 2 * $max + 1],
        ], $sql . ' UNSIGNED');
    }

    public function testTimePrecisionAndNegativeBorrow(): void
    {
        for ($fsp = 0; $fsp <= 6; ++$fsp) {
            $width = intdiv($fsp + 1, 2);
            $zero = str_repeat("\0", $width);
            $suffix = $fsp ? '.' . str_repeat('0', $fsp) : '';
            $samples = [["\x80\0\0" . $zero, '00:00:00' . $suffix],
                ["\x7f\xff\xff" . $zero, '-00:00:01' . $suffix]];
            if ($fsp) {
                // 负一单位小数，奇数精度的最低存储位补零。
                $fraction = $fsp % 2 ? 10 : 1;
                $smallest = '.' . str_repeat('0', $fsp - 1) . '1';
                $samples[] = ["\x7f\xff\xff" . substr(pack('N', -$fraction), -$width), '-00:00:00' . $smallest];
                $samples[] = ["\x80\0\0" . substr(pack('N', $fraction), -$width), '00:00:00' . $smallest];
            }
            self::verify("\x13", chr($fsp), $samples, "TIME({$fsp})");
        }
    }

    public function testEveryBitWidth(): void
    {
        for ($bits = 1; $bits <= 64; ++$bits) {
            $bytes = intdiv($bits + 7, 8);
            $highest = 1 << (($bits - 1) % 8);
            self::verify("\x10", pack('CC', $bits % 8, intdiv($bits, 8)), [
                [str_repeat("\0", $bytes), 0],
                [chr($highest) . str_repeat("\0", $bytes - 1), $bits === 64 ? '9223372036854775808' : 1 << ($bits - 1)],
                [chr(2 * $highest - 1) . str_repeat("\xff", $bytes - 1),
                    $bits === 64 ? '18446744073709551615' : PHP_INT_MAX >> (63 - $bits)],
            ], "BIT({$bits})");
        }
    }

    public function testLengthPrefixesAndNull(): void
    {
        foreach ([254, 255, 256, 257] as $length) {
            $value = str_repeat('a', $length - 1) . "\0";
            foreach (['VARCHAR', 'VARBINARY'] as $type) {
                $format = $length < 256 ? 'C' : 'v';
                self::verify("\x0f", pack('v', $length), [
                    [pack($format, $length) . $value, $value], [pack($format, 0), ''], ['', null],
                ], "{$type}({$length})" . ($type === 'VARCHAR' ? ' CHARACTER SET latin1' : ''));
            }
        }
        foreach ([1 => 'TINY', 2 => '', 3 => 'MEDIUM', 4 => 'LONG'] as $width => $prefix) {
            $samples = [];
            foreach ([0, 255, 256, 65535, 65536] as $length) {
                if ($length < 1 << (8 * $width)) {
                    $value = str_repeat("\0", $length);
                    $samples[] = [substr(pack('V', $length), 0, $width) . $value, $value];
                }
            }
            foreach (['TEXT', 'BLOB'] as $type) {
                self::verify("\xfc", chr($width), $samples, $prefix . $type);
            }
        }
    }

    public function testMemberWidths(): void
    {
        foreach ([255, 256] as $count) {
            $members = implode("','", range(1, $count));
            $width = $count === 255 ? 1 : 2;
            $format = $width === 1 ? 'C' : 'v';
            self::verify("\xfe", "\xf7" . chr($width), [
                [pack($format, 0), ''], [pack($format, 1), '1'], [pack($format, $count), (string) $count], ['', null],
            ], "ENUM('{$members}')");
        }
        foreach ([8 => 1, 9 => 2, 16 => 2, 17 => 3, 24 => 3, 25 => 4, 32 => 4, 33 => 8, 64 => 8] as $count => $width) {
            $members = implode("','", range(1, $count));
            $pair = substr(pack('P', 1 | (1 << ($count - 1))), 0, $width);
            self::verify("\xfe", "\xf8" . chr($width), [
                [str_repeat("\0", $width), ''], [$pair, "1,{$count}"], ['', null],
            ], "SET('{$members}')");
        }
    }

    private static function bitmap(string $bits): string
    {
        $bytes = '';
        foreach (str_split($bits, 8) as $byte) {
            $bytes .= chr(bindec(strrev($byte)));
        }
        return $bytes;
    }

    #[TestWith([7])]
    #[TestWith([8])]
    #[TestWith([9])]
    #[TestWith([15])]
    #[TestWith([16])]
    #[TestWith([17])]
    #[TestWith([64])]
    #[TestWith([65])]
    #[TestWith([257])]
    public function testUpdateBitmaps(int $count): void
    {
        $signs = str_repeat("\0", intdiv($count + 7, 8));
        $decoder = new RowDecoder(self::map(str_repeat("\x01", $count), '', "\x01" . chr(strlen($signs)) . $signs)->data);
        foreach ([false, true] as $sparse) {
            $maps = $rows = '';
            $expected = [];
            foreach ([0, 1] as $row) {
                foreach ([0, 1] as $side) {
                    $present = $nulls = $values = '';
                    $image = [];
                    for ($i = 0; $i < $count; ++$i) {
                        $include = !$sparse || ($i + $side) % 3 !== 0;
                        $present .= (int) $include;
                        if ($include) {
                            $null = ($i + $row + $side) % 4 === 0;
                            $nulls .= (int) $null;
                            $image[$i] = $null ? null : ($i + $row + $side) % 127;
                            if (!$null) {
                                $values .= chr($image[$i]);
                            }
                        }
                    }
                    if ($row === 0) {
                        $maps .= self::bitmap($present);
                    }
                    $rows .= self::bitmap($nulls) . $values;
                    $expected[] = $image;
                }
            }
            $event = self::rows($maps . $rows, $count, type: EventType::UPDATE_ROWS);
            $actual = [];
            foreach ($decoder->decode($event, $sparse) as $change) {
                array_push($actual, $change->before, $change->after);
            }
            self::assertSame($expected, $actual);
        }
    }
}
