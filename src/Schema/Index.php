<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\Schema\Enum\IndexType;

final class Index
{
    /** @param list<IndexPart> $parts */
    public function __construct(
        public readonly bool $unique,
        public readonly array $parts,
        public readonly IndexType $kind = IndexType::BTREE,
        public readonly ?string $name = null,
        public readonly bool $implicit = false,
        public readonly bool $explicitAlgorithm = false,
    ) {
    }

    /** @return list<string|null> */
    public function columns(): array
    {
        return array_column($this->parts, 'column');
    }

    public function toArray(): array
    {
        $row = ['unique' => $this->unique, 'columns' => $this->columns()];
        foreach ($this->parts as $i => $part) {
            if ($part->prefixLength !== null) {
                $row['prefixes'][$i] = $part->prefixLength;
            }
            if ($part->descending) {
                $row['descending'][$i] = true;
            }
        }
        if ($this->kind !== IndexType::BTREE) {
            $row['type'] = $this->kind->name;
        }
        if ($this->explicitAlgorithm) {
            $row['explicitAlgorithm'] = true;
        }
        return $row;
    }

    /** 外键只要求对应的最左成员完整且升序。 */
    public function canSupportForeignKey(array $columns): bool
    {
        if ($this->kind !== IndexType::BTREE) {
            return false;
        }
        foreach ($columns as $i => $name) {
            $part = $this->parts[$i] ?? null;
            if (!$part || !$part->isFullColumn() || $part->descending
                || IdentifierCase::lower($part->column) !== IdentifierCase::lower($name)) {
                return false;
            }
        }
        return true;
    }

    /** 自动生成的索引本身只能由完整升序列组成。 */
    public function isImplicitCandidate(): bool
    {
        if ($this->unique || $this->kind !== IndexType::BTREE) {
            return false;
        }
        foreach ($this->parts as $part) {
            if (!$part->isFullColumn() || $part->descending) {
                return false;
            }
        }
        return true;
    }
}
