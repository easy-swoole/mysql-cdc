<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Schema\Table;

/** 一次表结构操作的两端。多表改名按 SQL 中的执行顺序排列。 */
final class SchemaChange
{
    public function __construct(
        public readonly ?string $beforeDatabase,
        public readonly ?string $beforeTable,
        public readonly ?Table $beforeSchema,
        public readonly ?string $afterDatabase,
        public readonly ?string $afterTable,
        public readonly ?Table $afterSchema,
        /** EXCHANGE PARTITION 主表的分区名，下一项为交换表。 */
        public readonly ?string $partition = null,
    ) {
    }

    /** 同一不可变定义可用于改名或 LIKE，名称和定义都要比较。 */
    public function hasStructureChange(): bool
    {
        if ($this->beforeSchema === null && $this->afterSchema === null) {
            return false;
        }
        return $this->beforeDatabase !== $this->afterDatabase
            || $this->beforeTable !== $this->afterTable
            || $this->beforeSchema !== $this->afterSchema;
    }
}
