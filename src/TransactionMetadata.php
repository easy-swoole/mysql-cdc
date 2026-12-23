<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** @internal 完整物理组的只读元数据。XA 终态始终使用结束组的信息。 */
final class TransactionMetadata
{
    public function __construct(
        public readonly ?string $gtid,
        public readonly int|string|null $xid,
        public readonly int $serverId,
        public readonly string $serverUuid,
        public readonly string $binlogFile,
        public readonly int $startPosition,
        public readonly int $endPosition,
        public readonly int $timestamp,
        public readonly ?int $originalCommitTimestamp = null,
        public readonly ?int $immediateCommitTimestamp = null,
        public readonly int|string|null $lastCommitted = null,
        public readonly int|string|null $sequenceNumber = null,
    ) {
    }
}
