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
    ) {
        $id = $gtid === null ? '' : " GTID {$gtid}";
        parent::__construct("{$binlogFile}:{$startPosition}{$id} 事务超过 {$limitName} 上限 {$limit}，实际 {$actual}");
    }
}
