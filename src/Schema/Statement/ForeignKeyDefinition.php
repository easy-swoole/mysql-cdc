<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

/** 外键声明与实际支持它的索引分开处理。 */
final class ForeignKeyDefinition
{
    /** @param list<string> $columns */
    public function __construct(
        public readonly ?string $constraintName,
        public readonly ?string $indexName,
        public readonly array $columns,
        public readonly bool $cascading,
    ) {
    }

    public function implicitIndexName(): ?string
    {
        return $this->constraintName ?? $this->indexName;
    }
}
