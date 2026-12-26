<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use Closure;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;

/** @internal 在同一采集会话中按库读取有序列和真实主键。 */
final class SchemaSnapshotReader
{
    /** @param Closure(string):array $query */
    public function __construct(private readonly Closure $query)
    {
    }

    /** @return array{array, array} 按表名组织的有序列及库表元数据。 */
    public function read(): array
    {
        $rows = ($this->query)("SELECT t.TABLE_COLLATION, t.ENGINE, c.TABLE_NAME, c.COLUMN_NAME, c.ORDINAL_POSITION,
                c.COLUMN_TYPE, c.IS_NULLABLE, c.CHARACTER_SET_NAME,
                c.COLLATION_NAME, c.EXTRA, c.GENERATION_EXPRESSION
            FROM information_schema.COLUMNS c
            JOIN information_schema.TABLES t USING (TABLE_SCHEMA, TABLE_NAME)
            WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE'
            ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION");
        $tables = [];
        // 与库默认排序规则一起读名称，即使库里没有视图也会返回一行。
        $database = ($this->query)("SELECT d.db_collation, v.TABLE_NAME
            FROM (SELECT @@collation_database AS db_collation) d
            LEFT JOIN information_schema.TABLES v ON v.TABLE_SCHEMA = DATABASE() AND v.TABLE_TYPE = 'VIEW'");
        $metadata = ['collation' => $database[0]['db_collation'], 'tables' => []];
        foreach ($database as $row) {
            if (isset($row['TABLE_NAME'])) {
                $metadata['views'][$row['TABLE_NAME']] = true;
            }
        }
        foreach ($rows as $row) {
            $name = $row['TABLE_NAME'];
            if (!isset($tables[$name])) {
                $metadata['tables'][$name] = ['collation' => $row['TABLE_COLLATION'], 'primaryKey' => []];
                $engine = strtoupper($row['ENGINE']);
                if ($engine !== 'INNODB') {
                    $metadata['tables'][$name]['engine'] = $engine;
                }
            }
            unset($row['TABLE_NAME'], $row['TABLE_COLLATION'], $row['ENGINE']);
            $tables[$name][] = SnapshotCodec::normalizeDictionaryColumn($row);
        }
        // 不能用 COLUMN_KEY 代替真实主键，联合键的成员顺序也可能不同于物理列序。
        $keys = ($this->query)("SELECT TABLE_NAME, COLUMN_NAME, SEQ_IN_INDEX, SUB_PART, COLLATION
            FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND INDEX_NAME = 'PRIMARY'
            ORDER BY TABLE_NAME, SEQ_IN_INDEX");
        // 主键按表分组，只保留当前表的列名集合，避免为每个联合键成员重复扫描宽表。
        $current = null;
        foreach ($keys as $row) {
            $table = $row['TABLE_NAME'];
            $column = $row['COLUMN_NAME'];
            if ($current !== $table) {
                $current = $table;
                $available = array_fill_keys(array_column($tables[$table] ?? [], 'COLUMN_NAME'), true);
            }
            if (!isset($available[$column]) || (int) $row['SEQ_IN_INDEX'] !== count($metadata['tables'][$table]['primaryKey']) + 1) {
                throw new BootstrapException("主键与字段清单或成员顺序不一致：{$table}.{$column}");
            }
            unset($available[$column]);
            $metadata['tables'][$table]['primaryKey'][] = SnapshotCodec::primaryPart(
                $column, $row['SUB_PART'] === null ? null : (int) $row['SUB_PART'], $row['COLLATION'] === 'D',
            );
        }
        return [$tables, $metadata];
    }
}
