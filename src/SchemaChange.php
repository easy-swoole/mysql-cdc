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
    ) {
    }
}
