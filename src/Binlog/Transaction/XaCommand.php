<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Transaction;

use EasySwoole\MysqlCdc\Exception\BinlogException;

/** @internal 已识别的 XA 控制语句。 */
final class XaCommand
{
    private function __construct(
        public readonly string $action,
        public readonly string $xaId,
    ) {
    }

    public static function parse(string $sql): self
    {
        // MySQL 写 binlog 时会把客户端给出的 XID 转为规范的十六进制形式。
        $pattern = "/^XA\s+(START|END|COMMIT|ROLLBACK)\s+X'((?:[0-9A-F]{2}){0,64})',"
            . "\s*X'((?:[0-9A-F]{2}){0,64})',\s*([0-9]{1,10})$/D";
        if (!preg_match($pattern, strtoupper($sql), $parts) || (int) $parts[4] > 0xffffffff) {
            throw new BinlogException('无法识别 XA 语句或分支标识');
        }
        return new self($parts[1], XaId::format(hex2bin($parts[2]), hex2bin($parts[3]), (int) $parts[4]));
    }
}
