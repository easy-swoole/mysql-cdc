<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

/** 表只接收已解析的列和有序主键成员。 */
final class Table
{
    /**
     * @param list<Column> $columns
     * @param list<IndexPart> $primaryKey
     */
    public function __construct(
        private readonly array $columns,
        public readonly string $collation,
        public readonly array $primaryKey = [],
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
        foreach ($primaryKey as $part) {
            if ($part->column === null || !isset($seen[IdentifierCase::lower($part->column)])) {
                throw new SchemaException("主键列不存在：{$part->column}");
            }
        }
    }

    /** @return list<Column> */
    public function columns(): array
    {
        return $this->columns;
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

    /** @return list<string> */
    public function getPrimaryKey(): array
    {
        return array_column($this->primaryKey, 'column');
    }
}
