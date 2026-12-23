<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** @internal VERSION() 与格式描述中的版本都转换为 MySQL 版本注释使用的整数。 */
final class ServerVersion
{
    /** 复制系统变量和复制会话变量从同一个版本开始采用 source / replica 命名。 */
    public static function usesSourceTerminology(string $version): bool
    {
        $number = self::number($version) ?? throw new \RuntimeException("无法识别源版本：{$version}");
        return $number >= 80026;
    }

    public static function number(string $version): ?int
    {
        if (!preg_match('/^(\d+)\.(\d+)\.(\d+)/', $version, $parts)) {
            return null;
        }
        return $parts[1] * 10000 + $parts[2] * 100 + $parts[3];
    }
}
