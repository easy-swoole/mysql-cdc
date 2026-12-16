<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

/** 不可变表结构。数组接口仅负责与已有的 information_schema 结构互转。 */
final class Table
{
    /** @var list<Column> */
    private readonly array $columns;
    /** @var array<string,Index>|null */
    private readonly ?array $indexes;
    private readonly array $rawExpressions;
    public readonly array $implicitIndexes;

    /**
     * @param list<Column|array> $columns
     * @param array<string,Index|array>|null $indexes 旧快照可能没有索引定义。
     */
    public function __construct(
        array $columns,
        public readonly ?string $collation,
        ?array $indexes,
        array $implicitIndexes = [],
        array $rawExpressions = [],
        public readonly string $engine = 'INNODB',
    ) {
        if (!$columns) {
            throw new SchemaException('表必须包含字段');
        }
        $seen = $resolved = $raw = [];
        foreach ($columns as $i => $column) {
            if (is_array($column)) {
                if (($column['ORDINAL_POSITION'] ?? null) !== $i + 1 || !isset($column['COLUMN_NAME'])) {
                    throw new SchemaException('字段名称重复、缺失或顺序异常');
                }
                $column = Column::fromArray($column, !in_array($column['COLUMN_NAME'], $rawExpressions, true));
            }
            $name = strtolower($column->name);
            if ($name === '' || isset($seen[$name]) || $column->position !== $i + 1) {
                throw new SchemaException('字段名称重复、缺失或顺序异常');
            }
            $seen[$name] = true;
            $resolved[] = $column;
            if (!$column->attributes->expressionNormalized) {
                $raw[] = $column->name;
            }
        }
        $this->columns = $resolved;
        $this->rawExpressions = $raw;
        foreach ($indexes ?? [] as $name => $index) {
            if (is_array($index)) {
                $indexes[$name] = Index::fromArray($index, (string) $name, in_array((string) $name, $implicitIndexes, true));
            }
        }
        $this->indexes = $indexes;
        $this->implicitIndexes = array_map('strval', array_keys(
            array_filter($indexes ?? [], static fn(Index $index) => $index->implicit),
        ));
    }

    /** @return list<Column> */
    public function columns(): array
    {
        return $this->columns;
    }

    /** @return array<string,Index> */
    public function indexes(): array
    {
        return $this->indexes ?? throw new SchemaException('旧断点缺少索引定义，不能推断历史主键');
    }

    public function getColumns(): array
    {
        return array_map(static fn(Column $column) => $column->toArray(), $this->columns);
    }

    public function getColumnNames(): array
    {
        return array_column($this->columns, 'name');
    }

    public function getColumn(string $name): array
    {
        foreach ($this->columns as $column) {
            if (strcasecmp($column->name, $name) === 0) {
                return $column->toArray();
            }
        }
        throw new SchemaException("字段不存在：{$name}");
    }

    public function getIndexes(): array
    {
        return array_map(static fn(Index $index) => $index->toArray(), $this->indexes());
    }

    public function getPrimaryKey(): array
    {
        return $this->indexes()['PRIMARY']->columns ?? [];
    }

    public function metadata(): array
    {
        $metadata = ['collation' => $this->collation, 'indexes' => $this->indexes === null ? null : $this->getIndexes()];
        if ($this->engine !== 'INNODB') {
            $metadata['engine'] = $this->engine;
        }
        if ($this->implicitIndexes) {
            $metadata['implicitIndexes'] = $this->implicitIndexes;
        }
        if ($this->rawExpressions) {
            $metadata['rawExpressions'] = $this->rawExpressions;
        }
        return $metadata;
    }
}
