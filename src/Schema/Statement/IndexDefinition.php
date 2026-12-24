<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\IndexPart;

final class IndexDefinition
{
    /** @param list<IndexPart> $parts */
    public function __construct(
        public readonly ?string $name,
        public readonly array $parts,
        public readonly bool $unique = false,
        public readonly IndexType $kind = IndexType::BTREE,
        public readonly bool $explicitAlgorithm = false,
    ) {
    }
}
