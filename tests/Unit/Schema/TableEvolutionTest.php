<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Schema\Builder\SchemaApplier;
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\OrdersSchema;
use EasySwoole\MysqlCdc\Tests\Support\RejectedDdl;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class TableEvolutionTest extends TestCase
{
    public function testApplierBuildsWithoutRepositoryAndDoesNotChangeSource(): void
    {
        $applier = new SchemaApplier(new SchemaContext('SHOP', true, 'latin1_swedish_ci'));
        [$tables, $defaults] = $applier->apply(DdlParser::parse('CREATE TABLE T (id INT PRIMARY KEY, a VARCHAR(8))'), [], []);
        [$next] = $applier->apply(DdlParser::parse('ALTER TABLE T ADD b VARCHAR(8) FIRST, DEFAULT CHARSET=utf8mb4'), $tables, $defaults);
        self::assertSame(['id', 'a'], $tables['shop']['t']->getColumnNames());
        self::assertSame(['b', 'id', 'a'], $next['shop']['t']->getColumnNames());
        self::assertSame('utf8mb4', $next['shop']['t']->columns()[0]->charset);
        self::assertSame('latin1', $next['shop']['t']->columns()[2]->charset);
    }

    public function testSecondaryIndexOperationsReuseTableAndStillDescribeBothEnds(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)');
        $original = $schema->getTable('db', 't');
        foreach ([
            'CREATE INDEX ix ON t(a)',
            'ALTER TABLE t RENAME INDEX ix TO renamed',
            'ALTER TABLE t DROP INDEX renamed, ADD UNIQUE INDEX uk(a,b), ADD INDEX fx ((b+1))',
            'DROP INDEX uk ON t',
        ] as $sql) {
            $changes = $schema->applyStatement('db', DdlParser::parse($sql));
            self::assertCount(1, $changes, $sql);
            self::assertSame($original, $changes[0]->beforeSchema, $sql);
            self::assertSame($original, $changes[0]->afterSchema, $sql);
            self::assertSame($original, $schema->getTable('db', 't'), $sql);
        }
    }

    public function testSecondaryIndexesCannotHideDefinitionOrPrimaryKeyChanges(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE t (id INT PRIMARY KEY, a INT NOT NULL)');
        $schema->apply('db', 'ALTER TABLE t ADD INDEX ix(a), ADD COLUMN b INT, ENGINE=MyISAM');
        self::assertSame(['id', 'a', 'b'], $schema->getTable('db', 't')->getColumnNames());
        self::assertSame('MYISAM', $schema->getTable('db', 't')->engine);
        $schema->apply('db', 'ALTER TABLE t DROP INDEX ix, DROP INDEX `Primary`, ADD PRIMARY KEY(a)');
        self::assertSame(['a'], $schema->getTable('db', 't')->getPrimaryKey());
        $schema->apply('db', 'ALTER TABLE t ADD KEY k(b), DROP CONSTRAINT `primary`');
        self::assertSame([], $schema->getTable('db', 't')->getPrimaryKey());
        $schema->apply('db', 'ALTER TABLE t ADD UNIQUE KEY uk(b), ADD PRIMARY KEY(id)');
        self::assertSame(['id'], $schema->getTable('db', 't')->getPrimaryKey());
    }

    public function testConditionalActionsHaveNoSideEffects(): void
    {
        $r = new SchemaRepository();
        $r->apply('db', 'CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR(8), KEY ix (a))');
        $before = $r->snapshot('db');
        $r->apply('db', 'ALTER TABLE t ADD COLUMN IF NOT EXISTS a INT UNIQUE FIRST,
            MODIFY COLUMN IF EXISTS missing INT UNIQUE, ADD INDEX IF NOT EXISTS ix(id)');
        self::assertSame($before, $r->snapshot('db'));
        $r->apply('db', 'ALTER TABLE absent IF EXISTS ADD b INT');
        self::assertSame($before, $r->snapshot('db'));
    }

    public function testExchangePreservesOriginalColumnIdentity(): void
    {
        $r = new SchemaRepository();
        $r->apply('shop', 'CREATE TABLE t (a INT PRIMARY KEY, b INT, c INT, KEY ix(b,c))');
        $r->apply('shop', 'ALTER TABLE t CHANGE a b INT, CHANGE b a INT');
        $table = $r->getTable('shop', 't');
        self::assertSame(['b','a','c'], $table->getColumnNames());
        self::assertSame(['b'], $table->getPrimaryKey());
        $r->apply('shop', 'ALTER TABLE t CHANGE a z INT, ADD a VARCHAR(10)');
        self::assertSame(['b','z','c','a'], $r->getTable('shop', 't')->getColumnNames());
    }

    public function testAfterCannotReferToSlotBeingMoved(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE t (id INT, x INT, a INT)');
        $before = $schema->getTable('db', 't');
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('字段不能位于自身之后');
        try {
            $schema->apply('db', 'ALTER TABLE t ADD b INT, MODIFY COLUMN a INT AFTER A');
        } finally {
            self::assertSame($before, $schema->getTable('db', 't'));
            self::assertSame(['id','x','a'], $before->getColumnNames());
        }
    }

    public function testAlterPublishesNewColumnOrderAndPreservesPrimaryKeyOrder(): void
    {
        $schema = OrdersSchema::create();
        $before = $schema->getTable('shop', 'orders');
        self::assertSame(['tenant', 'id'], $before->getPrimaryKey());

        $schema->apply('shop', OrdersSchema::ALTER);
        $table = $schema->getTable('shop', 'orders');
        self::assertSame(['id', 'tenant', 'name'], $before->getColumnNames());
        self::assertSame(['tenant', 'id', 'status', 'title'], $table->getColumnNames());
        self::assertSame(['tenant', 'id'], $table->getPrimaryKey());
        self::assertSame("enum('a,b','x''y')", $table->getColumn('status')['COLUMN_TYPE']);
        self::assertSame('latin1_swedish_ci', $table->getColumn('status')['COLLATION_NAME']);
    }

    public static function autoIncrementDeclarations(): Generator
    {
        // 使用普通索引，避免主键的非空规则掩盖属性声明的顺序差异。
        yield 'AUTO_INCREMENT NULL' => ['AUTO_INCREMENT NULL', 'YES'];
        yield 'NULL AUTO_INCREMENT' => ['NULL AUTO_INCREMENT', 'NO'];
        yield 'AUTO_INCREMENT' => ['AUTO_INCREMENT', 'NO'];
    }

    #[DataProvider('autoIncrementDeclarations')]
    public function testAutoIncrementNullabilityDependsOnAttributeOrder(string $attributes, string $nullable): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', "CREATE TABLE t (a INT {$attributes}, KEY (a))");
        $column = $schema->getTable('db', 't')->getColumn('a');
        self::assertSame($nullable, $column['IS_NULLABLE']);
        self::assertSame('auto_increment', $column['EXTRA']);
        self::assertArrayNotHasKey('COLUMN_KEY', $column);
    }

    public function testPositionUsesFinalNamesAndPreservesEqualTypeColumns(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('shop', 'CREATE TABLE t (a INT, b INT, c INT)');
        $schema->apply('shop', 'ALTER TABLE t CHANGE a x INT AFTER y, CHANGE b y INT, MODIFY c INT FIRST');
        $table = $schema->getTable('shop', 't');
        self::assertSame(['c', 'y', 'x'], $table->getColumnNames());
        self::assertSame([1, 2, 3], array_column($table->getColumns(), 'ORDINAL_POSITION'));
    }

    #[DataProviderExternal(RejectedDdl::class, 'columnAndIndexErrors')]
    public function testRejectsConflictsOnlyWhenApplyingParsedOperations(string $ddl, string $reason): void
    {
        $statement = DdlParser::parse($ddl);
        $schema = OrdersSchema::create();
        $schema->apply('shop', OrdersSchema::ALTER);
        $original = $schema->snapshot('shop');
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage($reason);
        try {
            $schema->applyStatement('shop', $statement);
        } finally {
            self::assertSame($original, $schema->snapshot('shop'));
        }
    }
}
