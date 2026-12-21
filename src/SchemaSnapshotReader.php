<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use Closure;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\Parser\IndexParser;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;

/** @internal 从同一个采集连接读取当前库的有序列和索引。 */
final class SchemaSnapshotReader
{
    /** @param Closure(string): array $query */
    public function __construct(private readonly Closure $query)
    {
    }

    /** @return array{array, array} 按表名组织的有序列及库表元数据。 */
    public function read(int $version): array
    {
        $rows = ($this->query)("SELECT t.TABLE_COLLATION, t.ENGINE, c.TABLE_NAME, c.COLUMN_NAME, c.ORDINAL_POSITION,
                c.COLUMN_TYPE, c.IS_NULLABLE, c.COLUMN_KEY, c.CHARACTER_SET_NAME,
                c.COLLATION_NAME, c.EXTRA, c.GENERATION_EXPRESSION
            FROM information_schema.COLUMNS c
            JOIN information_schema.TABLES t USING (TABLE_SCHEMA, TABLE_NAME)
            WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE'
            ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION");
        $tables = [];
        $metadata = [
            'collation' => ($this->query)('SELECT @@collation_database AS db_collation')[0]['db_collation'],
            'tables' => [],
        ];
        foreach ($rows as $row) {
            $name = $row['TABLE_NAME'];
            if (!isset($tables[$name])) {
                $metadata['tables'][$name] = ['collation' => $row['TABLE_COLLATION'], 'indexes' => []];
                $engine = strtoupper($row['ENGINE']);
                if ($engine !== 'INNODB') {
                    $metadata['tables'][$name]['engine'] = $engine;
                }
            }
            unset($row['TABLE_NAME'], $row['TABLE_COLLATION'], $row['ENGINE']);
            $tables[$name][] = SnapshotCodec::normalizeDictionaryColumn($row);
        }
        // COLUMN_KEY 无法表示联合主键顺序，也不能区分部分唯一索引与显式主键。
        $indexes = ($this->query)('SELECT TABLE_NAME, INDEX_NAME, INDEX_TYPE, NON_UNIQUE, COLUMN_NAME, SEQ_IN_INDEX, SUB_PART
            FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE()
            ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX');
        $byTable = [];
        foreach ($indexes as $index) {
            $table = $index['TABLE_NAME'];
            $name = $index['INDEX_NAME'];
            $byTable[$table][$name] ??= [
                'unique' => !(bool) $index['NON_UNIQUE'],
                'type' => $index['INDEX_TYPE'],
            ];
            $byTable[$table][$name]['columns'][] = $index['COLUMN_NAME'];
            if ($index['SUB_PART'] !== null) {
                $byTable[$table][$name]['prefixes'][$index['SEQ_IN_INDEX'] - 1] = (int) $index['SUB_PART'];
            }
        }
        foreach ($byTable as $table => $definitions) {
            $metadata['tables'][$table]['indexes'] = $this->orderedIndexes((string) $table, $definitions, $version);
        }
        return [$tables, $metadata];
    }

    /** STATISTICS 不区分默认和显式算法，也没有多个唯一键的声明顺序。 */
    private function orderedIndexes(string $table, array $indexes, int $version): array
    {
        $quoted = str_replace('`', '``', $table);
        $ddl = ($this->query)("SHOW CREATE TABLE `{$quoted}`")[0]['Create Table'];
        $ordered = [];
        foreach (IndexParser::fromShowCreate($ddl, $version) as $name => $declaration) {
            $index = $indexes[$name] ?? throw new BootstrapException("数据字典缺少索引：{$table}.{$name}");
            if ($declaration->explicitAlgorithm && in_array($declaration->kind, [IndexType::BTREE, IndexType::HASH], true)) {
                if ($declaration->kind->name !== $index['type']) {
                    throw new BootstrapException("索引算法与数据字典不一致：{$table}.{$name}");
                }
                $index['explicitAlgorithm'] = true;
            }
            $ordered[$name] = SnapshotCodec::decodeIndex($index)->toArray();
            unset($indexes[$name]);
        }
        if ($indexes) {
            throw new BootstrapException("建表语句缺少索引：{$table}." . array_key_first($indexes));
        }
        return $ordered;
    }
}
