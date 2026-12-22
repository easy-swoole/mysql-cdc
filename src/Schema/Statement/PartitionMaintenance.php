<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

/** @internal 保留分区或表空间子句的原始目标，独立于列结构演进。 */
final class PartitionMaintenance
{
    public function __construct(
        public readonly string $action,
        public readonly array $names = [],
        public readonly bool $all = false,
        public readonly ?int $count = null,
    ) {
    }
}
