<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Field;

use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;

/** @internal 保留零日期和字段声明的小数位数，TIMESTAMP 统一使用 UTC。 */
final class Temporal
{
    public static function date(Reader $input): string
    {
        $date = $input->uint24();
        return sprintf('%04d-%02d-%02d', $date >> 9, ($date >> 5) & 15, $date & 31);
    }

    public static function decode(Reader $input, FieldType $type, int $fsp): string
    {
        if ($fsp > 6) {
            throw new BinlogException('无效的时间小数精度');
        }
        $width = intdiv($fsp + 1, 2);
        $integer = match ($type) {
            FieldType::TIME2 => $input->bigEndian(3) - 0x800000,
            FieldType::DATETIME2 => $input->bigEndian(5) - 0x8000000000,
            FieldType::TIMESTAMP2 => $input->bigEndian(4),
        };
        $fraction = $input->bigEndian($width);
        if ($type === FieldType::TIME2 && $integer < 0 && $fraction !== 0) {
            // 负 TIME 的整数借了一位，小数以补码存放，包括 -00:00:00.000001。
            ++$integer;
            $fraction -= 1 << ($width * 8);
        }
        $micros = $fraction * 100 ** (3 - $width);
        if ($type === FieldType::TIMESTAMP2) {
            $date = $integer === 0 ? '0000-00-00 00:00:00' : gmdate('Y-m-d H:i:s', $integer);
            return $date . self::fraction($micros, $fsp);
        }
        return self::unpack($integer, $micros, $fsp, $type === FieldType::TIME2);
    }

    /** JSON 中的时间值使用内存格式，低 24 位保存微秒。 */
    public static function json(int $packed, int $type): string
    {
        $formatted = self::unpack(intdiv($packed, 1 << 24), $packed % (1 << 24), 6, $type === 11);
        return $type === 10 ? substr($formatted, 0, 10) : $formatted;
    }

    private static function unpack(int $integer, int $micros, int $fsp, bool $time): string
    {
        $prefix = '';
        if ($time) {
            $prefix = ($integer < 0 || $micros < 0) ? '-' : '';
            $integer = abs($integer);
        } else {
            $ym = $integer >> 22;
            $prefix = sprintf('%04d-%02d-%02d ', intdiv($ym, 13), $ym % 13, ($integer >> 17) & 31);
            $integer &= 0x1ffff;
        }
        return $prefix . sprintf('%02d:%02d:%02d', $integer >> 12, ($integer >> 6) & 63, $integer & 63)
            . self::fraction(abs($micros), $fsp);
    }

    private static function fraction(int $micros, int $fsp): string
    {
        if ($micros > 999999 || $micros % (10 ** (6 - $fsp)) !== 0) {
            throw new BinlogException('时间小数部分超出精度');
        }
        return $fsp ? '.' . substr(sprintf('%06d', $micros), 0, $fsp) : '';
    }
}
