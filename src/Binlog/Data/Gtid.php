<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\Binlog\EventData;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;

final class Gtid implements EventData
{
    private function __construct(
        public readonly int $flags,
        public readonly string $sid,
        public readonly int $gno,
        public readonly int|string|null $lastCommitted,
        public readonly int|string|null $sequenceNumber,
        /** 提交时间、事务长度等后续扩展原样保留。 */
        public readonly string $extension,
    ) {
    }

    public static function decode(Reader $body, bool $anonymous): self
    {
        $flags = $body->uint8();
        $hex = bin2hex($body->take(16));
        $sid = implode('-', [substr($hex, 0, 8), substr($hex, 8, 4), substr($hex, 12, 4),
            substr($hex, 16, 4), substr($hex, 20)]);
        $gno = $body->uint64();
        if (!is_int($gno) || $gno === PHP_INT_MAX || ($anonymous ? $gno !== 0 : $gno < 1)) {
            throw new BinlogException('GTID 事务编号无效');
        }
        $last = $sequence = null;
        if ($body->remaining()) {
            if ($body->uint8() !== 2) {
                throw new BinlogException('不支持的 GTID 逻辑时钟格式');
            }
            $last = $body->uint64();
            $sequence = $body->uint64();
        }
        return new self($flags, $sid, $gno, $last, $sequence, $body->rest());
    }
}
