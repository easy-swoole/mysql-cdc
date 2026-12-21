<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

/** @internal MySQL DECIMAL 的整数和小数部分各自按九位一组存储。 */
final class DecimalStorage
{
    private const BYTES = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

    public static function bytes(int $precision, int $scale): int
    {
        return self::part($precision - $scale) + self::part($scale);
    }

    private static function part(int $digits): int
    {
        return intdiv($digits, 9) * self::BYTES[9] + self::BYTES[$digits % 9];
    }

    public static function groupBytes(int $digits): int
    {
        return self::BYTES[$digits];
    }
}
