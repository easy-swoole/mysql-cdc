<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\ReplaysDdl;
use EasySwoole\MysqlCdc\Tests\Support\SchemaCases;
use EasySwoole\MysqlCdc\Tests\Support\UpstreamCases;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;
use RuntimeException;

#[Group('ddl')]
final class DdlRegressionTest extends TestCase
{
    use ReplaysDdl;

    public static function localCases(): Generator
    {
        $path = __DIR__ . '/../../fixtures/local/expected.json';
        $expected = json_decode(file_get_contents($path), true, 512, JSON_THROW_ON_ERROR);
        foreach (SchemaCases::cases() as $name => [$statements]) {
            if (!isset($expected[$name])) {
                throw new RuntimeException("缺少本地回归预期 {$name}");
            }
            yield $name => [$statements, $expected[$name]];
            unset($expected[$name]);
        }
        if ($expected) {
            throw new RuntimeException('缺少本地回归输入 ' . array_key_first($expected));
        }
    }

    #[DataProvider('localCases')]
    public function testDdlSequenceSurvivesReload(array $statements, array $steps): void
    {
        self::assertCount(count($statements), $steps);
        $schema = new SchemaRepository();
        $schema->apply('', 'CREATE DATABASE test');
        foreach ($statements as $i => $ddl) {
            $schema = $this->applyAndReload($schema, $ddl);
            $actual = self::definition($schema->snapshot('test'));
            ksort($actual['tables']);
            self::assertSame(self::reference($steps[$i]), $actual, '第 ' . ($i + 1) . ' 条 SQL ' . $ddl);
        }
    }

    #[DataProviderExternal(SchemaCases::class, 'canal')]
    public function testCanalFinalSchema(array $statements, array $reference): void
    {
        $expected = new SchemaRepository();
        $expected->apply('', 'CREATE DATABASE test');
        foreach ($reference as $ddl) {
            $expected->apply('test', $ddl);
        }
        $schema = $this->replayWithReload($statements);
        self::assertEquals($expected->snapshot('test'), $schema->snapshot('test'));
    }

    #[DataProviderExternal(UpstreamCases::class, 'cases')]
    public function testReplay(array $statements, array $case): void
    {
        $schema = new SchemaRepository($case['lowerCaseTableNames'] ?? false);
        $version = $case['serverVersion'] ?? null;
        $mode = $case['sqlMode'] ?? '';
        $database = $case['database'] ?? 'test';
        $schema->apply('', "CREATE DATABASE `{$database}`");
        foreach ($case['setup'] ?? [] as $ddl) {
            $schema->apply($database, $ddl, $version, $mode);
        }

        self::assertCount(count($statements), $case['steps']);
        foreach ($statements as $index => $ddl) {
            $expected = $case['steps'][$index];
            $label = '第 ' . ($index + 1) . ' 条 SQL ' . $ddl;
            if (isset($expected['use'])) {
                self::assertSame($expected['use'], trim(substr($ddl, 4), " ;\t\r\n"), $label);
                $database = $expected['use'];
                continue;
            }
            if (isset($expected['error'])) {
                $before = clone $schema;
                try {
                    $schema->apply($database, $ddl, $version, $mode);
                    self::fail("预期拒绝但已接受，{$label}");
                } catch (SchemaException $error) {
                    self::assertSame($expected['error'], $error->getMessage(), $label);
                    self::assertEquals($before, $schema, $label);
                }
                continue;
            }

            $schema->apply($database, $ddl, $version, $mode);
            foreach ($expected['databases'] as $name => $state) {
                if ($state === null) {
                    try {
                        $schema->snapshot($name);
                        self::fail("删除后仍存在数据库 {$name}");
                    } catch (SchemaException $error) {
                        self::assertSame("数据库不存在：{$name}", $error->getMessage(), $label);
                    }
                    continue;
                }
                $snapshot = $schema->snapshot($name);
                self::assertSame(self::reference($state), self::definition($snapshot), $label);
                $schema->load($name, $snapshot['tables'], $snapshot['metadata']);
                self::assertSame($snapshot, $schema->snapshot($name), $label);
            }
        }
    }

    /** 保持原始对照样本不变，仅比较 CDC 维护的历史结构。 */
    private static function reference(array $state): array
    {
        foreach ($state['tables'] as $name => $table) {
            $key = $table['indexes']['PRIMARY'] ?? [];
            $expected = ['collation' => $table['collation'], 'primaryKey' => []];
            foreach ($key['columns'] ?? [] as $i => $column) {
                $part = ['column' => $column];
                if (isset($key['prefixes'][$i])) {
                    $part['prefixLength'] = $key['prefixes'][$i];
                }
                if (!empty($key['descending'][$i])) {
                    $part['descending'] = true;
                }
                $expected['primaryKey'][] = $part;
            }
            unset($table['indexes'], $table['implicitIndexes']);
            foreach ($table['columns'] as $i => $values) {
                // 第五项是 MySQL 的 COLUMN_KEY 展示值。
                array_splice($values, 4, 1);
                $table['columns'][$i] = $values;
            }
            $state['tables'][$name] = $expected + $table;
        }
        return $state;
    }

    /** 压缩字段名，保留列序、类型、字符集、主键及其他解码元数据。 */
    private static function definition(array $snapshot): array
    {
        $definition = $snapshot['metadata'];
        foreach ($snapshot['tables'] as $name => $columns) {
            foreach ($columns as $column) {
                $definition['tables'][$name]['columns'][] = [
                    $column['COLUMN_NAME'], $column['ORDINAL_POSITION'], $column['COLUMN_TYPE'],
                    $column['IS_NULLABLE'], $column['CHARACTER_SET_NAME'],
                    $column['COLLATION_NAME'], $column['EXTRA'], $column['GENERATION_EXPRESSION'],
                ];
            }
        }
        return $definition;
    }
}
