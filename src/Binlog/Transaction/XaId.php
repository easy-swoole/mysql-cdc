<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Transaction;

/** @internal QUERY 和 XA_PREPARE 使用相同的分支键，保留二进制内容和无符号格式号。 */
final class XaId
{
    public static function format(string $global, string $branch, int $format): string
    {
        return sprintf("X'%s',X'%s',%d", bin2hex($global), bin2hex($branch), $format);
    }
}
