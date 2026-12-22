<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\Schema\Enum\IndexType;

final class IndexDefinition
{
    public function __construct(
        public readonly ?string $name,
        public readonly array $columns,
        public readonly bool $unique = false,
        public readonly array $prefixes = [],
        public readonly IndexType $kind = IndexType::BTREE,
        public readonly bool $explicitAlgorithm = false,
        public readonly bool $cascading = false,
    ) {
    }
}
