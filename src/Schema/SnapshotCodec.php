<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\Schema\Builder\ColumnResolver;
use EasySwoole\MysqlCdc\Schema\Enum\GeneratedType;
use EasySwoole\MysqlCdc\Schema\Parser\Lexer;
use EasySwoole\MysqlCdc\Schema\Parser\TypeParser;

/** 在 MySQL 数据字典、快照数组和已解析的结构对象之间转换，不访问数据库。 */
final class SnapshotCodec
{
    /** 首次采集也使用与 DDL 演进相同的二进制成员表示，保留其余字典字段。 */
    public static function normalizeDictionaryColumn(array $row): array
    {
        // MySQL 8 的 COLUMNS 视图将 binary 的字符集和排序规则同时显示为 NULL。
        if (($row['CHARACTER_SET_NAME'] ?? 'binary') === 'binary'
            && ($row['COLLATION_NAME'] ?? 'binary') === 'binary'
            && preg_match('/^(?:enum|set)\(/i', $row['COLUMN_TYPE'])) {
            $row['CHARACTER_SET_NAME'] = $row['COLLATION_NAME'] = 'binary';
            $row['COLUMN_TYPE'] = self::decodeColumn($row)->columnType->toColumnTypeString(binaryMembers: true);
        }
        return $row;
    }

    public static function decodeColumn(array $row, bool $normalized = true): Column
    {
        $s = Lexer::scan($row['COLUMN_TYPE']);
        $type = ColumnResolver::type(TypeParser::parse($s), $row['CHARACTER_SET_NAME'] ?? 'binary');
        $s->finish();
        return new Column(
            $row['COLUMN_NAME'], $type, $row['IS_NULLABLE'] === 'YES', $row['COLLATION_NAME'],
            self::decodeAttributes($row, $normalized), $row['ORDINAL_POSITION'],
        );
    }

    private static function decodeAttributes(array $row, bool $normalized): ColumnAttributes
    {
        $extra = $row['EXTRA'];
        $generated = match (true) {
            str_contains($extra, 'VIRTUAL GENERATED') => GeneratedType::VIRTUAL,
            str_contains($extra, 'STORED GENERATED') => GeneratedType::STORED,
            default => null,
        };
        preg_match('/on update (\S+)/i', $extra, $matches);
        return new ColumnAttributes(
            $generated, $row['GENERATION_EXPRESSION'] ?? '', $normalized,
            str_contains($extra, 'DEFAULT_GENERATED'), $matches[1] ?? null,
            str_contains($extra, 'auto_increment'), str_contains($extra, 'NOT SECONDARY'),
            str_contains($extra, 'INVISIBLE'),
        );
    }

    public static function decodeTable(array $rows, array $metadata): Table
    {
        if (!isset($metadata['collation'])) {
            throw new SchemaException('快照缺少表默认排序规则');
        }
        if (!is_array($metadata['primaryKey'] ?? null) || !array_is_list($metadata['primaryKey'])) {
            throw new SchemaException('快照缺少有序主键定义');
        }
        $columns = [];
        $raw = $metadata['rawExpressions'] ?? [];
        foreach ($rows as $i => $row) {
            if (($row['ORDINAL_POSITION'] ?? null) !== $i + 1 || !isset($row['COLUMN_NAME'])) {
                throw new SchemaException('字段名称重复、缺失或顺序异常');
            }
            $columns[] = self::decodeColumn($row, !in_array($row['COLUMN_NAME'], $raw, true));
        }

        $primaryKey = [];
        foreach ($metadata['primaryKey'] as $part) {
            $primaryKey[] = new IndexPart($part['column'], $part['prefixLength'] ?? null, $part['descending'] ?? false);
        }
        return new Table($columns, $metadata['collation'], $primaryKey, $metadata['engine'] ?? 'INNODB');
    }

    /** 采集、DDL 和事务载荷共用同一主键成员格式。 */
    public static function primaryPart(string $column, ?int $length, bool $descending): array
    {
        $part = ['column' => $column];
        if ($length !== null) {
            $part['prefixLength'] = $length;
        }
        if ($descending) {
            $part['descending'] = true;
        }
        return $part;
    }

    /** @param array<string,Table> $tables */
    public static function encode(array $tables, string $collation): array
    {
        $columns = $definitions = [];
        foreach ($tables as $name => $table) {
            [$columns[$name], $definitions[$name]] = self::encodeTable($table);
        }
        return [
            'tables' => $columns,
            'metadata' => ['collation' => $collation, 'tables' => $definitions],
        ];
    }

    /** @return array{array, array} 有序列定义与表元数据，顺序与 decodeTable 的参数一致。 */
    public static function encodeTable(Table $table): array
    {
        return [$table->getColumns(), self::encodeMetadata($table)];
    }

    public static function encodeMetadata(Table $table): array
    {
        $metadata = [
            'collation' => $table->collation,
            'primaryKey' => array_map(static fn(IndexPart $part) => self::primaryPart(
                $part->column, $part->prefixLength, $part->descending,
            ), $table->primaryKey),
        ];
        if ($table->engine !== 'INNODB') {
            $metadata['engine'] = $table->engine;
        }
        foreach ($table->columns() as $column) {
            if (!$column->attributes->expressionNormalized) {
                $metadata['rawExpressions'][] = $column->name;
            }
        }
        return $metadata;
    }
}
