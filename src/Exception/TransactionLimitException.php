<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Exception;

final class TransactionLimitException extends \RuntimeException
{
    public function __construct(
        public readonly string $binlogFile,
        public readonly int $startPosition,
        public readonly ?string $gtid,
        public readonly string $limitName,
        public readonly int $limit,
        public readonly int $actual,
        /** 组头预判时 actual 是声明长度，不能累计为已读字节。 */
        public readonly bool $declared = false,
    ) {
        $id = $gtid === null ? '' : " GTID {$gtid}";
        $source = $declared ? '组头声明' : '实际';
        parent::__construct("{$binlogFile}:{$startPosition}{$id} 事务超过 {$limitName} 上限 {$limit}，{$source} {$actual}");
    }
}
