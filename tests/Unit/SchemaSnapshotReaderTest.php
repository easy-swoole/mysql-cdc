<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use Closure;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Runtime\SchemaSnapshotReader;
use EasySwoole\MysqlCdc\Runtime\SourceInspector;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\ServerVersion;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine;
use Throwable;

final class SchemaSnapshotReaderTest extends TestCase
{
    #[TestWith(['8.0.46', 80046])]
    #[TestWith(['8.4.13-commercial', 80413])]
    public function testSnapshotUsesDeclarationOrderAndDictionaryMetadata(string $source, int $expected): void
    {
        $version = ServerVersion::number($source);
        self::assertSame($expected, $version);
        [$columns, $metadata] = $this->reader('HASH')->read($version);
        self::assertSame('utf8mb4_0900_ai_ci', $metadata['collation']);
        $table = SnapshotCodec::decodeTable($columns['t`1'], $metadata['tables']['t`1']);
        self::assertSame(['id', 'v'], $table->getColumnNames());
        self::assertSame('MEMORY', $table->engine);
        self::assertSame('utf8mb4_bin', $table->collation);
        self::assertSame(['z', 'a'], array_keys($table->getIndexes()));
        self::assertSame(['v', 'id'], $table->getIndexes()['z']['columns']);
        self::assertSame('HASH', $table->getIndexes()['z']['type']);
        self::assertTrue($table->getIndexes()['z']['explicitAlgorithm']);
    }

    public function testInconsistentAlgorithmCannotPublishSnapshot(): void
    {
        $this->expectException(BootstrapException::class);
        $this->expectExceptionMessage('索引算法与数据字典不一致');
        $this->reader('BTREE')->read(80413);
    }

    #[TestWith(['uuid'])]
    #[TestWith(['db_name'])]
    #[TestWith(['source_id'])]
    #[TestWith(['lower_case_table_names'])]
    #[TestWith(['version'])]
    public function testWorkerMustUseSameSource(string $field): void
    {
        $identity = ['uuid' => 'source', 'source_id' => 1, 'db_name' => 'shop', 'version' => '8.4.13',
            'lower_case_table_names' => 0];
        $this->expectException(BootstrapException::class);
        $this->expectExceptionMessage($field);
        SourceInspector::checkWorkerSource($identity, [$field => 'different'] + $identity);
    }

    #[TestWith([31, false])]
    #[TestWith([32, false])]
    #[TestWith([40, true])]
    public function testParallelReadsAreBoundedAndJoined(int $size, bool $fail): void
    {
        $names = array_map(static fn(int $i) => "t{$i}", range(1, $size));
        $serial = self::dictionary($names);
        $expected = (new SchemaSnapshotReader($serial))->read(80413);
        $active = $peak = $opened = $closed = 0;
        $seen = [];
        $query = static function (string $sql) use ($serial, $fail, &$seen, &$active, &$peak): array {
            if (!str_starts_with($sql, 'SHOW CREATE TABLE')) {
                return $serial($sql);
            }
            $seen[] = $sql;
            $peak = max($peak, ++$active);
            try {
                Coroutine::sleep(str_contains($sql, 't1`') ? 0.004 : 0.001);
                if ($fail && str_contains($sql, 't2`')) {
                    throw new BootstrapException('字典查询失败');
                }
                return $serial($sql);
            } finally {
                --$active;
            }
        };
        $reader = new SchemaSnapshotReader($query, static function (Closure $read) use ($query, &$opened, &$closed) {
            ++$opened;
            try {
                $read($query);
            } finally {
                ++$closed;
            }
        });
        $result = $error = $closedAtReturn = null;
        Coroutine\run(static function () use ($reader, &$result, &$error, &$closedAtReturn, &$closed): void {
            try {
                $result = $reader->read(80413);
            } catch (Throwable $failure) {
                $error = $failure;
            }
            $closedAtReturn = $closed;
        });
        self::assertSame($size < 32 ? 0 : 3, $opened);
        self::assertSame($opened, $closedAtReturn);
        self::assertSame($opened + 1, $peak);
        if ($fail) {
            self::assertNull($result);
            self::assertInstanceOf(BootstrapException::class, $error);
            self::assertSame('字典查询失败', $error->getMessage());
            self::assertLessThan($size, count($seen));
        } else {
            self::assertNull($error);
            self::assertSame($expected, $result);
            self::assertCount($size, array_unique($seen));
            self::assertCount($size, $seen);
        }
    }

    private static function dictionary(array $names): Closure
    {
        return static fn(string $sql) => match (true) {
            str_contains($sql, 'information_schema.COLUMNS') => array_map(static fn($name) => [
                'TABLE_NAME' => $name, 'TABLE_COLLATION' => 'utf8mb4_bin', 'ENGINE' => 'InnoDB',
                'COLUMN_NAME' => 'id', 'ORDINAL_POSITION' => 1, 'COLUMN_TYPE' => 'int', 'IS_NULLABLE' => 'NO',
                'COLUMN_KEY' => 'PRI', 'CHARACTER_SET_NAME' => null, 'COLLATION_NAME' => null, 'EXTRA' => '',
                'GENERATION_EXPRESSION' => '',
            ], $names),
            str_contains($sql, '@@collation_database') => [['db_collation' => 'utf8mb4_bin']],
            str_contains($sql, 'information_schema.STATISTICS') => array_map(static fn($name) => [
                'TABLE_NAME' => $name, 'NON_UNIQUE' => 0, 'COLLATION' => 'A', 'SUB_PART' => null, 'INDEX_NAME' => 'PRIMARY',
                'INDEX_TYPE' => 'BTREE', 'COLUMN_NAME' => 'id', 'SEQ_IN_INDEX' => 1,
            ], $names),
            default => [['Create Table' => 'CREATE TABLE t (id INT NOT NULL, PRIMARY KEY (id) USING BTREE)']],
        };
    }

    private function reader(string $algorithm): SchemaSnapshotReader
    {
        $column = [
            'TABLE_NAME' => 't`1', 'TABLE_COLLATION' => 'utf8mb4_bin', 'ENGINE' => 'MEMORY',
            'COLUMN_TYPE' => 'int', 'IS_NULLABLE' => 'NO', 'COLUMN_KEY' => 'MUL',
            'CHARACTER_SET_NAME' => null, 'COLLATION_NAME' => null, 'EXTRA' => '', 'GENERATION_EXPRESSION' => '',
        ];
        $index = ['TABLE_NAME' => 't`1', 'NON_UNIQUE' => 1, 'COLLATION' => 'A', 'SUB_PART' => null];
        $z = ['INDEX_NAME' => 'z', 'INDEX_TYPE' => $algorithm] + $index;
        return new SchemaSnapshotReader(static fn(string $sql): array => match (true) {
            str_contains($sql, 'information_schema.COLUMNS') => [
                ['COLUMN_NAME' => 'id', 'ORDINAL_POSITION' => 1] + $column,
                ['COLUMN_NAME' => 'v', 'ORDINAL_POSITION' => 2] + $column,
            ],
            str_contains($sql, '@@collation_database') => [['db_collation' => 'utf8mb4_0900_ai_ci']],
            str_contains($sql, 'information_schema.STATISTICS') => [
                ['INDEX_NAME' => 'a', 'INDEX_TYPE' => 'BTREE', 'COLUMN_NAME' => 'id', 'SEQ_IN_INDEX' => 1] + $index,
                ['COLUMN_NAME' => 'v', 'SEQ_IN_INDEX' => 1] + $z,
                ['COLUMN_NAME' => 'id', 'SEQ_IN_INDEX' => 2] + $z,
            ],
            $sql === 'SHOW CREATE TABLE `t``1`' => [[
                'Create Table' => 'CREATE TABLE `t``1` (id INT NOT NULL, v INT NOT NULL,
                    KEY z (v,id) USING HASH, KEY a (id) USING BTREE) ENGINE=MEMORY',
            ]],
        });
    }
}
