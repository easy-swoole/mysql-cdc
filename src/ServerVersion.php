<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** @internal VERSION() 与格式描述中的版本都转换为 MySQL 版本注释使用的整数。 */
final class ServerVersion
{
    public static function number(string $version): ?int
    {
        if (!preg_match('/^(\d+)\.(\d+)\.(\d+)/', $version, $parts)) {
            return null;
        }
        return $parts[1] * 10000 + $parts[2] * 100 + $parts[3];
    }
}
