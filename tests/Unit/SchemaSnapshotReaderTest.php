<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Runtime\SchemaSnapshotReader;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class SchemaSnapshotReaderTest extends TestCase
{
    #[TestWith([1])]
    #[TestWith([31])]
    #[TestWith([32])]
    #[TestWith([100])]
    public function testThreeQueriesRegardlessOfTableCount(int $count): void
    {
        $queries = [];
        $reader = new SchemaSnapshotReader(static function (string $sql) use (&$queries, $count): array {
            $queries[] = $sql;
            if (str_contains($sql, 'information_schema.COLUMNS')) {
                self::assertStringNotContainsString('COLUMN_KEY', $sql);
                $rows = [];
                for ($i = 0; $i < $count; ++$i) {
                    foreach (['a', 'b'] as $position => $name) {
                        $rows[] = ['TABLE_NAME' => "t{$i}", 'TABLE_COLLATION' => 'utf8mb4_bin', 'ENGINE' => 'MEMORY',
                            'COLUMN_NAME' => $name, 'COLUMN_TYPE' => 'varchar(32)', 'ORDINAL_POSITION' => $position + 1];
                    }
                }
                return $rows;
            }
            if (str_contains($sql, '@@collation_database')) {
                self::assertStringContainsString("TABLE_TYPE = 'VIEW'", $sql);
                return [['db_collation' => 'latin1_bin', 'TABLE_NAME' => 'v1'],
                    ['db_collation' => 'latin1_bin', 'TABLE_NAME' => 'v2']];
            }
            self::assertStringContainsString("INDEX_NAME = 'PRIMARY'", $sql);
            self::assertStringContainsString('ORDER BY TABLE_NAME, SEQ_IN_INDEX', $sql);
            return [
                ['TABLE_NAME' => 't0', 'COLUMN_NAME' => 'b', 'SEQ_IN_INDEX' => 1, 'SUB_PART' => 5, 'COLLATION' => 'D'],
                ['TABLE_NAME' => 't0', 'COLUMN_NAME' => 'a', 'SEQ_IN_INDEX' => 2, 'SUB_PART' => null, 'COLLATION' => 'A'],
            ];
        });
        [$columns, $metadata] = $reader->read();
        self::assertCount(3, $queries);
        self::assertCount($count, $columns);
        self::assertSame('latin1_bin', $metadata['collation']);
        self::assertSame(['v1' => true, 'v2' => true], $metadata['views']);
        self::assertSame('MEMORY', $metadata['tables']['t0']['engine']);
        self::assertSame([['column' => 'b', 'prefixLength' => 5, 'descending' => true], ['column' => 'a']],
            $metadata['tables']['t0']['primaryKey']);
        if ($count > 1) {
            self::assertSame([], $metadata['tables']['t1']['primaryKey']);
        }
    }

    #[TestWith(['missing','a',1])]
    #[TestWith(['t','missing',1])]
    #[TestWith(['t','a',2])]
    public function testUnboundKeyStopsCollection(string $table, string $name, int $position): void
    {
        $reader = new SchemaSnapshotReader(static fn(string $sql): array => match (true) {
            str_contains($sql, 'COLUMNS') => [['TABLE_NAME' => 't', 'TABLE_COLLATION' => 'utf8mb4_bin',
                'ENGINE' => 'InnoDB', 'COLUMN_NAME' => 'a', 'COLUMN_TYPE' => 'int']],
            str_contains($sql, '@@collation_database') => [['db_collation' => 'latin1_bin']],
            default => [['TABLE_NAME' => $table, 'COLUMN_NAME' => $name, 'SEQ_IN_INDEX' => $position]],
        });
        $this->expectException(BootstrapException::class);
        $reader->read();
    }
}
