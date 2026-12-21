<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\SchemaSnapshotReader;
use EasySwoole\MysqlCdc\ServerVersion;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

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

    private function reader(string $algorithm): SchemaSnapshotReader
    {
        $column = [
            'TABLE_NAME' => 't`1', 'TABLE_COLLATION' => 'utf8mb4_bin', 'ENGINE' => 'MEMORY',
            'COLUMN_TYPE' => 'int', 'IS_NULLABLE' => 'NO', 'COLUMN_KEY' => 'MUL',
            'CHARACTER_SET_NAME' => null, 'COLLATION_NAME' => null, 'EXTRA' => '', 'GENERATION_EXPRESSION' => '',
        ];
        $index = ['TABLE_NAME' => 't`1', 'NON_UNIQUE' => 1, 'SUB_PART' => null];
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
