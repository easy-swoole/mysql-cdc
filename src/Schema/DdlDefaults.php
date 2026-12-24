<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

/** 只影响当前 DDL 中未显式指定的属性，不跨语句继承。 */
final class DdlDefaults
{
    public function __construct(
        public readonly int|string $utf8mb4Collation = 'utf8mb4_0900_ai_ci',
        public readonly bool $explicitDefaultsForTimestamp = true,
        public readonly int|string|null $serverCollation = null,
    ) {
    }
}
