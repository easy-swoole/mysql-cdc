<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\Index;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\ReplaysDdl;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class SchemaModelTest extends TestCase
{
    use ReplaysDdl;

    public function testTypedColumnsAndIndexKindsSurviveExport(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', "CREATE TABLE t (id INT PRIMARY KEY, amount DECIMAL(12,4) UNSIGNED, ts TIMESTAMP(3),
            data VARBINARY(40), pt POINT NOT NULL SRID 4326, tag TEXT, v INT AS (CASE WHEN id>0 THEN 1 ELSE 0 END),
            SPATIAL KEY sx(pt), FULLTEXT KEY ft(tag))");
        $snapshot = $schema->snapshot('db');
        $copy = new SchemaRepository();
        $copy->load('db', $snapshot['tables'], $snapshot['metadata']);
        $table = $copy->getTable('db', 't');
        self::assertEquals($schema->getTable('db', 't'), $table);
        [$id, $amount, $time, $binary, , , $generated] = $table->columns();
        self::assertTrue($id->columnType->isInteger());
        self::assertFalse($id->nullable);
        self::assertTrue($amount->columnType->isNumeric());
        self::assertSame(12, $amount->columnType->precision);
        self::assertSame(4, $amount->columnType->scale);
        self::assertSame('decimal(12,4) unsigned', $amount->columnType->toColumnTypeString());
        self::assertSame(3, $time->columnType->fsp);
        self::assertTrue($time->columnType->isTemporal());
        self::assertTrue($binary->columnType->isBinary());
        self::assertFalse($generated->attributes->expressionNormalized);
        self::assertSame('CASE WHEN id>0 THEN 1 ELSE 0 END', $generated->attributes->expression);
        self::assertSame(IndexType::SPATIAL, $table->indexes()['sx']->kind);
        self::assertSame(IndexType::FULLTEXT, $table->indexes()['ft']->kind);
    }

    public function testColumnMetadataAndExpressionSourceSurviveReload(): void
    {
        $expression = "CASE WHEN id > 0 THEN 'yes, ()' ELSE 'no' END";
        $schema = $this->replayWithReload([
            "CREATE TABLE t (id BIGINT UNSIGNED, amount DECIMAL(12,4), ts TIMESTAMP(3), v ENUM('a,b','c''d'), options SET('a','b'),
              label VARCHAR(12) AS ({$expression}), stored_id BIGINT AS (id + 1) STORED, tail INT)",
            'ALTER TABLE t ALTER COLUMN tail SET INVISIBLE, ALTER COLUMN amount SET DEFAULT (rand())',
            'ALTER TABLE t ALTER COLUMN tail SET DEFAULT (1 + 2)',
        ]);
        $table = $schema->getTable('test', 't');
        $columns = $table->columns();
        self::assertTrue($columns[0]->unsigned);
        self::assertSame('decimal', $columns[1]->type);
        self::assertSame(12, $columns[1]->length);
        self::assertSame(4, $columns[1]->scale);
        self::assertSame(3, $columns[2]->fractionalSecondsPrecision());
        self::assertSame(['a,b', "c'd"], $columns[3]->members());
        self::assertSame(['a','b'], $columns[4]->members());
        self::assertTrue($columns[5]->isVirtual());
        self::assertSame($expression, $columns[5]->toArray()['GENERATION_EXPRESSION']);
        self::assertTrue($columns[6]->isStored());
        self::assertSame('DEFAULT_GENERATED INVISIBLE', $columns[7]->toArray()['EXTRA']);
        self::assertSame($table->getColumns(), array_map(static fn($column) => $column->toArray(), $columns));
    }

    public function testColumnDictionaryRoundTripAndKeyLengths(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE t (a BIT(9), b DECIMAL(12,4), c TIMESTAMP(3), d DATETIME(6), e VARCHAR(16))');
        $columns = $schema->getTable('db', 't')->columns();
        self::assertSame([2, 6, 6, 8, 16], array_map(static fn(Column $column) => $column->keyLength(), $columns));
        foreach ($columns as $column) {
            self::assertEquals($column, Column::fromArray($column->toArray()));
        }
    }

    public function testIndexDictionaryPreservesPrefixPositionsAndAlgorithm(): void
    {
        $row = ['unique' => true, 'columns' => ['id', 'code'], 'prefixes' => [1 => 5], 'explicitAlgorithm' => true];
        $index = Index::fromArray($row, 'ix');
        self::assertSame('ix', $index->name);
        self::assertSame(IndexType::BTREE, $index->kind);
        self::assertTrue($index->covers(['id']));
        self::assertFalse($index->covers(['id', 'code']));
        self::assertSame($row, $index->toArray());
    }
}
