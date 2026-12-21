<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\Schema\Enum\IndexType;

final class Index
{
    /** @param list<string|null> $columns 函数索引的表达式位置为 null。 */
    public function __construct(
        public readonly bool $unique,
        public readonly array $columns,
        public readonly array $prefixes = [],
        public readonly IndexType $kind = IndexType::BTREE,
        public readonly ?string $name = null,
        public readonly bool $implicit = false,
        public readonly bool $explicitAlgorithm = false,
    ) {
    }

    public function toArray(): array
    {
        $row = ['unique' => $this->unique, 'columns' => $this->columns];
        if ($this->prefixes) {
            $row['prefixes'] = $this->prefixes;
        }
        if ($this->kind !== IndexType::BTREE) {
            $row['type'] = $this->kind->name;
        }
        if ($this->explicitAlgorithm) {
            $row['explicitAlgorithm'] = true;
        }
        return $row;
    }

    public function covers(array $columns): bool
    {
        if ($this->kind !== IndexType::BTREE) {
            return false;
        }
        foreach ($columns as $i => $name) {
            if (isset($this->prefixes[$i]) || IdentifierCase::lower($this->columns[$i] ?? '') !== IdentifierCase::lower($name)) {
                return false;
            }
        }
        return true;
    }
}
