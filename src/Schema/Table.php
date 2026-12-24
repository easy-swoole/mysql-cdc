<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

/** 表只接收已解析的列和索引。 */
final class Table
{
    public readonly array $implicitIndexes;

    /**
     * @param list<Column> $columns
     * @param array<string,Index> $indexes
     */
    public function __construct(
        private readonly array $columns,
        public readonly string $collation,
        private readonly array $indexes,
        public readonly string $engine = 'INNODB',
    ) {
        if (!$columns) {
            throw new SchemaException('表必须包含字段');
        }
        $seen = [];
        foreach ($columns as $i => $column) {
            $name = IdentifierCase::lower($column->name);
            if ($name === '' || isset($seen[$name]) || $column->position !== $i + 1) {
                throw new SchemaException('字段名称重复、缺失或顺序异常');
            }
            $seen[$name] = true;
        }
        $this->implicitIndexes = array_map('strval', array_keys(
            array_filter($indexes, static fn(Index $index) => $index->implicit),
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
        return $this->indexes;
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
        $target = IdentifierCase::lower($name);
        foreach ($this->columns as $column) {
            if (IdentifierCase::lower($column->name) === $target) {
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
        return isset($this->indexes['PRIMARY']) ? $this->indexes['PRIMARY']->columns() : [];
    }
}
