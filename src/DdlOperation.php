<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 语句声明的动作。受影响行数和结构差异不能从动作本身推断。 */
final class DdlOperation
{
    /** @param list<string> $partitions */
    public function __construct(
        public readonly DdlOperationType $type,
        public readonly string $database,
        public readonly ?string $table = null,
        public readonly ?string $newDatabase = null,
        public readonly ?string $newTable = null,
        public readonly ?string $column = null,
        public readonly ?string $newColumn = null,
        public readonly array $partitions = [],
        public readonly bool $allPartitions = false,
        public readonly ?string $exchangeDatabase = null,
        public readonly ?string $exchangeTable = null,
        public readonly ?int $partitionCount = null,
    ) {
    }
}
