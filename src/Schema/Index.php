<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\Schema\Enum\IndexType;

final class Index
{
    public readonly IndexType $kind;
    public readonly bool $fulltext;

    /** @param list<string|null> $columns 函数索引的表达式位置为 null。 */
    public function __construct(
        public readonly bool $unique,
        public readonly array $columns,
        public readonly array $prefixes = [],
        bool $fulltext = false,
        ?IndexType $kind = null,
        public readonly ?string $name = null,
        public readonly bool $implicit = false,
        public readonly bool $explicitAlgorithm = false,
    ) {
        $this->kind = $kind ?? ($fulltext ? IndexType::FULLTEXT : IndexType::BTREE);
        $this->fulltext = $this->kind === IndexType::FULLTEXT;
    }

    public static function fromArray(array $row, ?string $name = null, bool $implicit = false): self
    {
        $kind = IndexType::tryFrom(strtolower($row['type'] ?? 'btree'))
            ?? throw new SchemaException("不支持的索引类型：{$row['type']}");
        return new self(
            $row['unique'], $row['columns'], $row['prefixes'] ?? [],
            kind: $kind, name: $name, implicit: $implicit, explicitAlgorithm: $row['explicitAlgorithm'] ?? false,
        );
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
            if (isset($this->prefixes[$i]) || strcasecmp($this->columns[$i] ?? '', $name) !== 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * 旧索引按原列身份重建，删除的成员连同前缀一起移除。新索引只能引用最终列名。
     * @param array<string,Column|null> $targets 列名对应的最终列，null 表示删除
     * @param array<string,Column> $replaced 被同名新增列接管的旧列
     */
    public function bind(array $targets, array $replaced = []): ?self
    {
        $members = $prefixes = [];
        foreach ($this->columns as $i => $name) {
            if ($name === null) {
                $members[] = null;
                continue;
            }
            $key = strtolower($name);
            if (!array_key_exists($key, $targets)) {
                throw new SchemaException("字段不存在：{$name}");
            }
            $column = $targets[$key];
            if ($column === null) {
                continue;
            }
            $length = $this->prefixLength($column, $this->prefixes[$i] ?? null, $replaced[$key] ?? null);
            if ($length !== null) {
                $prefixes[count($members)] = $length;
            }
            $members[] = $column->name;
        }
        return $members ? new self(
            $this->unique, $members, $prefixes, kind: $this->kind, name: $this->name, implicit: $this->implicit,
            explicitAlgorithm: $this->explicitAlgorithm,
        ) : null;
    }

    private function prefixLength(Column $column, ?int $length, ?Column $replaced): ?int
    {
        if ($this->kind === IndexType::FULLTEXT) {
            return null;
        }
        if (in_array($column->type, ['char', 'varchar', 'binary', 'varbinary'], true)) {
            $length ??= $replaced?->keyLength();
            return $length !== null && $length < $column->length ? $length : null;
        }
        if (preg_match('/^(?:tiny|medium|long)?(?:blob|text)$/', $column->type)) {
            return $length ?? $replaced?->keyLength();
        }
        if (in_array($column->type, ['geometry','point','linestring','polygon','multipoint','multilinestring','multipolygon','geomcollection'], true)) {
            return $length;
        }
        return null;
    }
}
