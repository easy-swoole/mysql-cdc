<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Field;

use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;

/** @internal NEWDECIMAL 每九位十进制数占四字节。始终返回定标字符串。 */
final class Decimal
{
    private const BYTES = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

    public static function decode(Reader $input, int $precision, int $scale): string
    {
        if ($precision < 1 || $precision > 65 || $scale > 30 || $scale > $precision) {
            throw new BinlogException("无效的 DECIMAL({$precision},{$scale})");
        }
        $integer = $precision - $scale;
        $size = self::size($integer) + self::size($scale);
        $packed = $input->take($size);
        $negative = (ord($packed[0]) & 0x80) === 0;
        $packed[0] = chr(ord($packed[0]) ^ 0x80);
        $digits = new Reader($negative ? ~$packed : $packed);
        $whole = self::group($digits, $integer % 9);
        for ($i = 9; $i <= $integer; $i += 9) {
            $whole .= self::group($digits, 9);
        }
        $value = ($negative ? '-' : '') . (ltrim($whole, '0') ?: '0');
        if ($scale) {
            $value .= '.';
            for ($i = 9; $i <= $scale; $i += 9) {
                $value .= self::group($digits, 9);
            }
            $value .= self::group($digits, $scale % 9);
        }
        return $value;
    }

    private static function size(int $digits): int
    {
        return intdiv($digits, 9) * 4 + self::BYTES[$digits % 9];
    }

    private static function group(Reader $digits, int $width): string
    {
        if (!$width) {
            return '';
        }
        $n = $digits->bigEndian(self::BYTES[$width]);
        if ($n >= 10 ** $width) {
            throw new BinlogException('DECIMAL 数字段超出位数');
        }
        return str_pad((string) $n, $width, '0', STR_PAD_LEFT);
    }
}
