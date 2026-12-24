<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Tests\Support\SchemaCases;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Protocol\Connection;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\Group;

#[Group('ddl')]
final class SchemaMysqlTest extends MySqlTestCase
{
    #[DataProviderExternal(SchemaCases::class, 'integration')]
    public function testEachDdlMatchesMySql(array $statements, string $mode = ''): void
    {
        $this->runInCoroutine(function () use ($statements, $mode): void {
            $sql = new Connection($this->config);
            $sql->connect();
            try {
                if ($this->dataName() === 'Canal/create.sql' || str_starts_with($this->dataName(), '单库/')) {
                    // 上游脚本使用零时间戳默认值，兼容设置只作用于本用例的独立连接。
                    $mode = 'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION';
                }
                if ($mode !== '') {
                    $sql->query("SET SESSION sql_mode = '{$mode}'");
                }
                $caseTest = str_starts_with($this->dataName(), '大小写/');
                $lowerCase = (int) $sql->query('SELECT @@lower_case_table_names AS setting')[0]['setting'] === 1;
                $version = null;
                if (str_contains(implode("\n", $statements), '/*!')) {
                    [$major, $minor, $patch] = explode('.', $sql->query('SELECT VERSION() AS v')[0]['v']);
                    $version = (int) $major * 10000 + (int) $minor * 100 + (int) $patch;
                }
                $database = 'cdc_schema_' . bin2hex(random_bytes(8));
                $sql->query("CREATE DATABASE `{$database}` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
                try {
                    $sql->query("USE `{$database}`");
                    $repository = new SchemaRepository($lowerCase);
                    foreach ($statements as $i => $ddl) {
                        try {
                            $repository->apply($database, $ddl, $version, $mode);
                        } catch (SchemaException $error) {
                            if (!$caseTest || $lowerCase || !str_starts_with($error->getMessage(), '表不存在：')) {
                                throw $error;
                            }
                            // 在大小写敏感的实例上，原始 SQL 也必须因引用了另一个表名而失败。
                            try {
                                $sql->query($ddl);
                                self::fail('MySQL 接受了仓库拒绝的大小写变更：' . $ddl);
                            } catch (MySqlException $serverError) {
                                self::assertContains($serverError->getCode(), [1051, 1146], $ddl);
                            }
                            $this->assertSchemaMatches($sql, $repository, $database, $ddl);
                            continue;
                        }
                        $sql->query($ddl);
                        if (preg_match('/\bSTART\s+TRANSACTION\b/i', $ddl)) {
                            $sql->query('COMMIT');
                        }
                        $this->assertSchemaMatches($sql, $repository, $database, '第 ' . ($i + 1) . ' 条 SQL ' . $ddl);
                        $snapshot = $repository->snapshot($database);
                        $repository = new SchemaRepository($lowerCase);
                        $repository->load($database, $snapshot['tables'], $snapshot['metadata']);
                        self::assertSame($snapshot, $repository->snapshot($database));
                    }
                } finally {
                    $sql->query("DROP DATABASE `{$database}`");
                }
            } finally {
                $sql->close();
            }
        });
    }

    /** 表和索引按名称匹配，列及联合索引成员保留列表顺序，区分 NULL、空字符串和数字。 */
    private static function canonicalSchema(array $values): array
    {
        if (!array_is_list($values)) {
            ksort($values);
        }
        foreach ($values as $key => $value) {
            if (is_array($value)) {
                $values[$key] = self::canonicalSchema($value);
            }
        }
        return $values;
    }

    /** 独立从 MySQL 查询列与索引，逐条比对，不使用解析器生成预期值。 */
    private function assertSchemaMatches(Connection $sql, SchemaRepository $repository, string $database, string $ddl): void
    {
        $snapshot = $repository->snapshot($database);
        $collation = $sql->query('SELECT DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = DATABASE()')[0]['DEFAULT_COLLATION_NAME'];
        self::assertSame($collation, $snapshot['metadata']['collation'], $ddl);
        $columns = $tables = [];
        foreach ($sql->query('SELECT c.TABLE_NAME, t.TABLE_COLLATION, t.ENGINE, c.COLUMN_NAME, c.ORDINAL_POSITION,
                c.COLUMN_TYPE, c.IS_NULLABLE, c.COLUMN_KEY, c.CHARACTER_SET_NAME, c.COLLATION_NAME,
                c.EXTRA, c.GENERATION_EXPRESSION FROM information_schema.COLUMNS c
                JOIN information_schema.TABLES t USING(TABLE_SCHEMA,TABLE_NAME)
                WHERE c.TABLE_SCHEMA = DATABASE() ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION') as $row) {
            $name = $row['TABLE_NAME'];
            $tables[$name] = ['collation' => $row['TABLE_COLLATION'], 'indexes' => []];
            $engine = strtoupper($row['ENGINE']);
            if ($engine !== 'INNODB') {
                $tables[$name]['engine'] = $engine;
            }
            unset($row['TABLE_NAME'], $row['TABLE_COLLATION'], $row['ENGINE']);
            // 同时校验实际数据字典导入再导出，独立于 SQL 解析生成的快照。
            self::assertSame(self::canonicalSchema($row), self::canonicalSchema(SnapshotCodec::decodeColumn($row)->toArray()), $ddl);
            $columns[$name][] = $row;
        }
        foreach ($sql->query('SELECT TABLE_NAME, INDEX_NAME, INDEX_TYPE, NON_UNIQUE, COLUMN_NAME, SEQ_IN_INDEX, SUB_PART, COLLATION
                FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE()
                ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX') as $row) {
            $table = $row['TABLE_NAME'];
            $key = $row['INDEX_NAME'];
            $tables[$table]['indexes'][$key]['unique'] = !(bool) $row['NON_UNIQUE'];
            $tables[$table]['indexes'][$key]['columns'][] = $row['COLUMN_NAME'];
            if ($row['INDEX_TYPE'] !== 'BTREE') {
                $tables[$table]['indexes'][$key]['type'] = $row['INDEX_TYPE'];
            }
            if ($row['COLLATION'] === 'D') {
                $tables[$table]['indexes'][$key]['descending'][$row['SEQ_IN_INDEX'] - 1] = true;
            }
            if ($row['SUB_PART'] !== null) {
                $tables[$table]['indexes'][$key]['prefixes'][$row['SEQ_IN_INDEX'] - 1] = (int) $row['SUB_PART'];
            }
        }
        // STATISTICS 只给出生效类型。SHOW CREATE TABLE 还保留了引擎接受的显式算法。
        foreach ($tables as $table => $definition) {
            if (!$definition['indexes']) {
                continue;
            }
            $quoted = str_replace('`', '``', (string) $table);
            $create = $sql->query("SHOW CREATE TABLE `{$quoted}`")[0]['Create Table'];
            preg_match_all('/^  (?:PRIMARY KEY|(?:UNIQUE )?KEY `((?:``|[^`])+)`) \(.*\) USING (BTREE|HASH)\b/m', $create, $matches, PREG_SET_ORDER);
            foreach ($matches as [, $name, $algorithm]) {
                $key = $name === '' ? 'PRIMARY' : str_replace('``', '`', $name);
                self::assertSame($algorithm, $tables[$table]['indexes'][$key]['type'] ?? 'BTREE', $ddl);
                $tables[$table]['indexes'][$key]['explicitAlgorithm'] = true;
            }
        }
        // 仅这组复杂表达式分别断言原文和服务器输出，其他用例继续逐字比较。
        if ($this->dataName() === '本地/生成列表达式保留原文') {
            self::assertSame(['label'], $snapshot['metadata']['tables']['t']['rawExpressions']);
            self::assertSame("CASE WHEN id > 0 THEN 'yes' ELSE 'no' END", $snapshot['tables']['t'][1]['GENERATION_EXPRESSION']);
            self::assertStringContainsString('case when', strtolower($columns['t'][1]['GENERATION_EXPRESSION']));
            unset($snapshot['metadata']['tables']['t']['rawExpressions']);
            unset($columns['t'][1]['GENERATION_EXPRESSION'], $snapshot['tables']['t'][1]['GENERATION_EXPRESSION']);
        }
        // STATISTICS 只返回索引本身。隐式来源额外验证其引用和下一条 DDL 的实际删除行为。
        foreach ($snapshot['metadata']['tables'] as $name => $definition) {
            foreach ($definition['implicitIndexes'] ?? [] as $key) {
                self::assertArrayHasKey($key, $tables[$name]['indexes'], $ddl);
                self::assertFalse($tables[$name]['indexes'][$key]['unique'], $ddl);
            }
            unset($snapshot['metadata']['tables'][$name]['implicitIndexes']);
        }
        self::assertSame(self::canonicalSchema($columns), self::canonicalSchema($snapshot['tables']), $ddl);
        self::assertSame(self::canonicalSchema($tables), self::canonicalSchema($snapshot['metadata']['tables']), $ddl);
    }
}
