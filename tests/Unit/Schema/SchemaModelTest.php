<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum as Base;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Tests\Support\ReplaysDdl;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class SchemaModelTest extends TestCase
{
    use ReplaysDdl;

    public function testTypedColumnsAndPrimaryKeySurviveExport(): void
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
        self::assertSame(Base::DECIMAL, $amount->columnType->base);
        self::assertSame(12, $amount->columnType->precision);
        self::assertSame(4, $amount->columnType->scale);
        self::assertSame('decimal(12,4) unsigned', $amount->columnType->toColumnTypeString());
        self::assertSame(3, $time->columnType->fsp);
        self::assertTrue($time->columnType->isTemporal());
        self::assertTrue($binary->columnType->isBinary());
        self::assertFalse($generated->attributes->expressionNormalized);
        self::assertSame('CASE WHEN id>0 THEN 1 ELSE 0 END', $generated->attributes->expression);
        self::assertSame(['id'], $table->getPrimaryKey());
    }

    public function testColumnMetadataAndExpressionSourceSurviveReload(): void
    {
        $expression = "CASE WHEN id > 0 THEN 'yes, ()' ELSE 'no' END";
        $schema = $this->replayWithReload([
            "CREATE TABLE t (id BIGINT UNSIGNED, v ENUM('a,b','c''d'), options SET('a','b'),
              label VARCHAR(12) AS ({$expression}), stored_id BIGINT AS (id + 1) STORED, tail INT)",
            'ALTER TABLE t ALTER COLUMN tail SET INVISIBLE',
            'ALTER TABLE t ALTER COLUMN tail SET DEFAULT (1 + 2)',
        ]);
        $table = $schema->getTable('test', 't');
        $columns = $table->columns();
        self::assertTrue($columns[0]->columnType->unsigned);
        self::assertSame(['a,b', "c'd"], $columns[1]->columnType->members);
        self::assertSame(['a','b'], $columns[2]->columnType->members);
        self::assertTrue($columns[3]->isVirtual());
        self::assertSame($expression, $columns[3]->toArray()['GENERATION_EXPRESSION']);
        self::assertTrue($columns[4]->isStored());
        self::assertSame('DEFAULT_GENERATED INVISIBLE', $columns[5]->toArray()['EXTRA']);
        self::assertSame($table->getColumns(), array_map(static fn($column) => $column->toArray(), $columns));
    }

    /** S408。约束名和执行选项不占列位置，后续的列属性和 AFTER 仍然有效。 */
    public function testNamedChecksKeepColumnAttributesAndOrder(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE t (id INT PRIMARY KEY, qty INT CONSTRAINT ck_qty CHECK (qty >= 0) NOT NULL,
                CONSTRAINT ck_id CHECK (id > 0) ENFORCED)',
            'ALTER TABLE t ADD price INT CONSTRAINT `CHECK` CHECK (price >= 0) NOT ENFORCED AFTER id',
            'ALTER TABLE t ADD total INT CONSTRAINT CHECK (total >= 0) ENFORCED',
        ]);
        $table = $schema->getTable('test', 't');
        self::assertSame(['id', 'price', 'qty', 'total'], $table->getColumnNames());
        self::assertSame(['id'], $table->getPrimaryKey());
        self::assertFalse($table->columns()[2]->nullable);
    }

    /** S409。布尔常量按字典格式保存，复杂表达式连同原文标志恢复。 */
    public function testBooleanLiteralsAreDistinctFromQuotedColumnNames(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE t (n INT, `TRUE` INT, g INT AS (n + TRUE) STORED, f INT AS (n + FaLsE),
                ref_n INT AS (`TRUE` + n), flag INT AS (IF(n > 0, TRUE, FALSE)))',
        ]);
        $table = $schema->getTable('test', 't');
        self::assertSame(['', '', '(`n` + true)', '(`n` + false)', '(`TRUE` + `n`)', 'IF(n > 0, TRUE, FALSE)'],
            array_column($table->getColumns(), 'GENERATION_EXPRESSION'));
        self::assertSame(['flag'], $schema->snapshot('test')['metadata']['tables']['t']['rawExpressions']);
        self::assertFalse($table->columns()[5]->attributes->expressionNormalized);
    }

    public function testColumnDictionaryRoundTrip(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE t (a BIT(9), b DECIMAL(12,4), c TIMESTAMP(3), d DATETIME(6), e VARCHAR(16))');
        $columns = $schema->getTable('db', 't')->columns();
        foreach ($columns as $column) {
            self::assertEquals($column, SnapshotCodec::decodeColumn($column->toArray()));
        }
    }

    public function testColumnTypeFamiliesAreIndependent(): void
    {
        $families = [
            'isBinary' => ['binary', 'varbinary', 'tinyblob', 'blob', 'mediumblob', 'longblob'],
            'isTemporal' => ['date', 'datetime', 'time', 'timestamp', 'year'],
            'hasFractionalSeconds' => ['datetime', 'time', 'timestamp'],
            'isFloatingPoint' => ['float', 'double'],
            'isStringWithLength' => ['char', 'varchar', 'binary', 'varbinary'],
            'isBlobOrText' => ['tinytext', 'text', 'mediumtext', 'longtext', 'tinyblob', 'blob', 'mediumblob', 'longblob'],
            'isCharacter' => ['char', 'varchar', 'tinytext', 'text', 'mediumtext', 'longtext', 'enum', 'set'],
            'isSpatial' => ['geometry', 'point', 'linestring', 'polygon', 'multipoint', 'multilinestring',
                'multipolygon', 'geomcollection'],
        ];
        foreach ($families as $method => $expected) {
            $matches = array_filter(Base::cases(), static fn(Base $base) => $base->$method());
            self::assertEqualsCanonicalizing($expected, array_column($matches, 'value'), $method);
        }
    }
}
