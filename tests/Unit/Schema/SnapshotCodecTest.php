<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class SnapshotCodecTest extends TestCase
{
    private const ID = [
        'COLUMN_NAME' => 'id', 'COLUMN_TYPE' => 'int', 'IS_NULLABLE' => 'NO',
        'CHARACTER_SET_NAME' => null, 'COLLATION_NAME' => null,
        'EXTRA' => 'auto_increment', 'GENERATION_EXPRESSION' => '',
        'ORDINAL_POSITION' => 1, 'COLUMN_KEY' => 'PRI',
    ];

    public function testDictionaryPreservesIndexOrderAndRawExpression(): void
    {
        $rows = [self::ID, [
            'COLUMN_NAME' => 'label', 'COLUMN_TYPE' => 'varchar(12)', 'IS_NULLABLE' => 'YES',
            'CHARACTER_SET_NAME' => 'latin1', 'COLLATION_NAME' => 'latin1_bin',
            'EXTRA' => 'VIRTUAL GENERATED INVISIBLE', 'GENERATION_EXPRESSION' => "CASE WHEN id>0 THEN 'x' END",
            'ORDINAL_POSITION' => 2, 'COLUMN_KEY' => 'MUL',
        ]];
        $definition = [
            'collation' => 'latin1_bin',
            'indexes' => [
                'PRIMARY' => ['unique' => true, 'columns' => ['id']],
                'ix' => ['unique' => false, 'columns' => ['label', null], 'prefixes' => [4], 'explicitAlgorithm' => true],
            ],
            'rawExpressions' => ['label'],
        ];
        $table = SnapshotCodec::decodeTable($rows, $definition);
        self::assertTrue($table->columns()[0]->attributes->autoIncrement);
        self::assertFalse($table->columns()[1]->attributes->expressionNormalized);
        self::assertSame(IndexType::BTREE, $table->indexes()['ix']->kind);
        self::assertSame([
            'tables' => ['t' => $rows],
            'metadata' => ['collation' => 'latin1_bin', 'tables' => ['t' => $definition]],
        ], SnapshotCodec::encode(['t' => $table], 'latin1_bin'));
    }

    public function testTableWithoutIndexesRoundTrips(): void
    {
        $rows = [['EXTRA' => '', 'COLUMN_KEY' => ''] + self::ID];
        $metadata = ['collation' => 'latin1_bin', 'indexes' => []];
        $table = SnapshotCodec::decodeTable($rows, $metadata);
        self::assertSame([], $table->indexes());
        $snapshot = SnapshotCodec::encode(['t' => $table], 'latin1_bin');
        self::assertSame($metadata, $snapshot['metadata']['tables']['t']);
    }

    public function testUnorderedDictionaryCannotCreateATable(): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('字段名称重复、缺失或顺序异常');
        SnapshotCodec::decodeTable([['ORDINAL_POSITION' => 2] + self::ID], ['collation' => 'latin1_bin', 'indexes' => []]);
    }
}
