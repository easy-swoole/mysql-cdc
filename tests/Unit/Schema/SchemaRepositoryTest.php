<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Schema\DdlDefaults;
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\OrdersSchema;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class SchemaRepositoryTest extends TestCase
{
    /** S420。前缀和分区数只按十进制数值判断。 */
    public function testPositiveNumbersAllowLeadingZeroes(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('test', 'CREATE TABLE t(code VARCHAR(20) NOT NULL, PRIMARY KEY(code(08)))');
        self::assertSame(8, $schema->getTable('test', 't')->primaryKey[0]->prefixLength);
        $schema->apply('test', 'CREATE TABLE p(id INT) PARTITION BY HASH(id) PARTITIONS 04');
        foreach (['0', '000', '1.5', '1e2'] as $invalid) {
            foreach (["ALTER TABLE t ADD INDEX ix(code({$invalid}))", "ALTER TABLE p ADD PARTITION PARTITIONS {$invalid}"] as $sql) {
                try {
                    $schema->apply('test', $sql);
                    self::fail($sql);
                } catch (SchemaException $error) {
                    self::assertStringContainsString('非法', $error->getMessage());
                }
            }
        }
    }

    public function testExplicitNameSessionNameAndNumberProduceIdenticalSnapshots(): void
    {
        $snapshots = [];
        foreach ([
            [' COLLATE UTF8MB4_GENERAL_CI', new DdlDefaults(65534, serverCollation: 65535)],
            [' CHARSET utf8mb4', new DdlDefaults('UTF8MB4_GENERAL_CI')],
            [' CHARSET utf8mb4', new DdlDefaults(45)],
            ['', new DdlDefaults(serverCollation: 'UTF8MB4_GENERAL_CI')],
            ['', new DdlDefaults(serverCollation: 45)],
        ] as [$options, $defaults]) {
            $repo = new SchemaRepository();
            $repo->apply('', 'CREATE DATABASE a' . $options, defaults: $defaults);
            $repo->apply('a', 'CREATE TABLE t (s VARCHAR(9))');
            $table = $repo->getTable('a', 't');
            self::assertSame('utf8mb4_general_ci', $repo->databaseCollation('a'));
            self::assertSame('utf8mb4_general_ci', $table->collation);
            self::assertSame('utf8mb4_general_ci', $table->columns()[0]->collation);
            $snapshots[] = $repo->snapshot('a');
            self::assertSame($snapshots[0], end($snapshots));
        }
    }

    #[TestWith([16383, 'varchar(16383)'])]
    #[TestWith([16384, 'mediumtext'])]
    #[TestWith([20000, 'mediumtext'])]
    public function testVarcharCapacityUsesEffectiveColumnCharset(int $length, string $expected): void
    {
        $repo = new SchemaRepository();
        $repo->apply('db', "CREATE TABLE t (v VARCHAR({$length})) CHARSET latin1");
        $repo->apply('db', 'ALTER TABLE t DEFAULT CHARACTER SET utf8mb4');
        $column = $repo->getTable('db', 't')->getColumns()[0];
        self::assertSame('latin1', $column['CHARACTER_SET_NAME']);
        self::assertSame("varchar({$length})", $column['COLUMN_TYPE']);

        $repo->apply('db', 'ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4');
        $column = $repo->getTable('db', 't')->getColumns()[0];
        self::assertSame('utf8mb4', $column['CHARACTER_SET_NAME']);
        self::assertSame($expected, $column['COLUMN_TYPE']);
    }

    public function testOversizedVariableDefinitionsUseTextOrBlobCapacity(): void
    {
        $repo = new SchemaRepository();
        $repo->apply('db', 'CREATE TABLE t (v VARCHAR(16384), b VARBINARY(65536)) CHARSET utf8mb4');
        $repo->apply('db', 'ALTER TABLE t ADD x VARCHAR(65536) CHARSET binary');
        $columns = $repo->getTable('db', 't')->getColumns();
        self::assertSame(['mediumtext', 'mediumblob', 'mediumblob'], array_column($columns, 'COLUMN_TYPE'));
        self::assertSame(['utf8mb4', null, null], array_column($columns, 'CHARACTER_SET_NAME'));

        $repo->apply('db', 'ALTER TABLE t MODIFY v VARCHAR(4194304), CHANGE b data VARBINARY(16777216)');
        $snapshot = $repo->snapshot('db');
        self::assertSame(['longtext', 'longblob', 'mediumblob'], array_column($snapshot['tables']['t'], 'COLUMN_TYPE'));
        // 恢复路径只解释已记录的定义，不再执行一次 DDL 的容量推导。
        $snapshot['tables']['t'][0]['COLUMN_TYPE'] = 'varchar(16384)';
        $repo->load('db', $snapshot['tables'], $snapshot['metadata']);
        self::assertSame($snapshot, $repo->snapshot('db'));
    }

    public function testUtf8AliasSurvivesSnapshotAndCharsetConversion(): void
    {
        $expected = null;
        foreach (['utf8mb3_general_ci', 'UTF8_GENERAL_CI', 'utf8_general_ci', 33] as $name) {
            $repo = new SchemaRepository();
            $repo->apply('', 'CREATE DATABASE a', defaults: new DdlDefaults(serverCollation: $name));
            $repo->apply('a', 'CREATE TABLE t (s TEXT, k VARCHAR(8) COLLATE UTF8_GENERAL_CI)');
            $snapshot = $repo->snapshot('a');
            $loaded = new SchemaRepository();
            $loaded->load('a', $snapshot['tables'], $snapshot['metadata']);
            self::assertSame('utf8mb3_general_ci', $loaded->databaseCollation('a'));
            foreach ($loaded->getTable('a', 't')->columns() as $column) {
                self::assertSame('utf8mb3_general_ci', $column->collation);
                self::assertSame('utf8mb3', $column->charset);
            }
            $loaded->apply('a', 'ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4');
            $converted = $loaded->snapshot('a');
            $expected ??= $converted;
            self::assertSame($expected, $converted);
            self::assertSame('utf8mb4', $loaded->getTable('a', 't')->columns()[0]->charset);
        }
    }

    public function testDatabaseCollationOnlyResolvesTheSelectedDefault(): void
    {
        $repo = new SchemaRepository();
        $unknown = new DdlDefaults(65534, serverCollation: 65535);
        $repo->apply('', 'CREATE DATABASE a COLLATE utf8mb4_bin', defaults: $unknown);
        $repo->apply('', 'CREATE DATABASE b', defaults: new DdlDefaults(serverCollation: 45));
        $repo->apply('', 'CREATE DATABASE c CHARSET utf8mb4', defaults: new DdlDefaults(255, serverCollation: 65535));
        $repo->apply('', 'CREATE DATABASE IF NOT EXISTS b', defaults: $unknown);
        $repo->apply('b', 'CREATE TABLE t (s VARCHAR(9))', defaults: $unknown);
        self::assertSame('utf8mb4_bin', $repo->databaseCollation('a'));
        self::assertSame('utf8mb4_general_ci', $repo->getTable('b', 't')->columns()[0]->collation);
        self::assertSame('utf8mb4_0900_ai_ci', $repo->databaseCollation('c'));
        foreach (['CREATE DATABASE d' => 65535, 'CREATE DATABASE d CHARSET utf8mb4' => 65534] as $sql => $id) {
            try {
                $repo->apply('', $sql, defaults: $unknown);
                self::fail();
            } catch (SchemaException $e) {
                self::assertStringContainsString((string) $id, $e->getMessage());
                self::assertNull($repo->databaseCollation('d'));
            }
        }
    }

    public function testDefaultsBelongToOneStatement(): void
    {
        $repo = new SchemaRepository();
        $defaults = new DdlDefaults('utf8mb4_general_ci', false);
        $repo->apply('', 'CREATE DATABASE test COLLATE utf8mb4_bin');
        $repo->apply('test', 'CREATE TABLE t (s VARCHAR(5), ts TIMESTAMP(3), later TIMESTAMP)', defaults: $defaults);
        $t = $repo->getTable('test', 't');
        self::assertSame('utf8mb4_bin', $t->collation);
        self::assertSame('DEFAULT_GENERATED on update CURRENT_TIMESTAMP(3)', $t->columns()[1]->attributes->extra());
        self::assertFalse($t->columns()[2]->nullable);
        self::assertNull($t->columns()[2]->attributes->onUpdate);
        $repo->apply('test', 'ALTER TABLE t ADD v VARCHAR(5) CHARACTER SET utf8mb4,
            ADD w VARCHAR(5) COLLATE utf8mb4_unicode_ci, ADD x VARCHAR(5) CHARSET latin1', defaults: $defaults);
        self::assertSame(['utf8mb4_bin', null, null, 'utf8mb4_general_ci', 'utf8mb4_unicode_ci', 'latin1_swedish_ci'],
            array_column($repo->getTable('test', 't')->columns(), 'collation'));
        $repo->apply('test', 'CREATE TABLE b (ts TIMESTAMP) CHARSET utf8mb4');
        self::assertSame('utf8mb4_0900_ai_ci', $repo->getTable('test', 'b')->collation);
        self::assertTrue($repo->getTable('test', 'b')->columns()[0]->nullable);
    }

    #[TestWith(['NULL', true, ''])]
    #[TestWith(["DEFAULT '2021-02-03 00:00:00'", false, ''])]
    #[TestWith(['DEFAULT CURRENT_TIMESTAMP', false, 'DEFAULT_GENERATED'])]
    #[TestWith(['ON UPDATE CURRENT_TIMESTAMP', false, 'on update CURRENT_TIMESTAMP'])]
    public function testOnlyFirstTimestampCanBePromoted(string $definition, bool $nullable, string $extra): void
    {
        $repo = new SchemaRepository();
        $repo->apply('test', "CREATE TABLE t (a TIMESTAMP {$definition}, b TIMESTAMP)", defaults: new DdlDefaults(
            explicitDefaultsForTimestamp: false,
        ));
        [$a, $b] = $repo->getTable('test', 't')->columns();
        self::assertSame($nullable, $a->nullable);
        self::assertSame($extra, $a->attributes->extra());
        self::assertSame('', $b->attributes->extra());
    }

    public function testBitMembersPreserveLeadingBytesAndUseTheColumnCharset(): void
    {
        $long = str_repeat('10100101', 9);
        $schema = new SchemaRepository();
        $schema->apply('test', "CREATE TABLE bits (
            e ENUM(B'', b'0', 0b000000000, B'{$long}') CHARACTER SET binary,
            s SET(B'0000000001100001',0b01100010) CHARACTER SET binary,
            v ENUM(0b11101001) CHARACTER SET latin1)");
        [$e, $s, $v] = $schema->getTable('test', 'bits')->columns();
        self::assertSame(['', "\0", "\0\0", str_repeat("\xa5", 9)], $e->columnType->members);
        self::assertSame(["\0a", 'b'], $s->columnType->members);
        self::assertSame(['é'], $v->columnType->members);
    }

    public function testCheckpointRestoresQualifiedNamesPrimaryKeyAndDatabaseDefaults(): void
    {
        $source = new SchemaRepository();
        $source->apply('', 'CREATE DATABASE Shop DEFAULT CHARSET latin1');
        $source->apply('Shop', 'CREATE TABLE Orders (id INT PRIMARY KEY, code VARCHAR(16), KEY ix(code(6))) ENGINE=MEMORY');
        $snapshot = $source->snapshot('Shop');
        $checkpoint = new Checkpoint('source', 'Shop', 'binlog.000031', 550, $snapshot['tables'], $snapshot['metadata'], 0);

        $exact = SchemaRepository::fromCheckpoint($checkpoint);
        self::assertSame($snapshot, $exact->snapshot('Shop'));
        self::assertFalse($exact->hasTable('shop', 'Orders'));
        self::assertFalse($exact->hasTable('Shop', 'orders'));

        $folded = SchemaRepository::fromCheckpoint(new Checkpoint(
            'source', 'Shop', 'binlog.000031', 550, $snapshot['tables'], $snapshot['metadata'], 1,
        ));
        self::assertTrue($folded->hasTable('SHOP', 'orders'));
        self::assertSame($folded->getTable('Shop', 'Orders'), $folded->getTable('shop', 'ORDERS'));
        self::assertSame(['orders'], array_keys($folded->snapshot('SHOP')['tables']));
        $folded->apply('SHOP', 'ALTER TABLE Orders RENAME COLUMN code TO value_code');
        $table = $folded->getTable('shop', 'orders');
        self::assertSame(['id'], $table->getPrimaryKey());
        self::assertSame('MEMORY', $table->engine);
        self::assertSame(['id'], $table->getPrimaryKey());
        self::assertSame('value_code', $table->getColumn('value_code')['COLUMN_NAME']);
        $folded->apply('shop', 'CREATE TABLE NewTable (v VARCHAR(8))');
        self::assertSame('latin1', $folded->getTable('SHOP', 'newtable')->getColumn('v')['CHARACTER_SET_NAME']);
        self::assertSame($snapshot, $exact->snapshot('Shop'));
    }

    public function testCheckpointRestoresMySqlNonAsciiNameRules(): void
    {
        $checkpoint = new Checkpoint('source', 'ДБ', 'log', 4, [], ['collation' => 'latin1_bin', 'tables' => []], 1);
        $schema = SchemaRepository::fromCheckpoint($checkpoint);
        $schema->apply('ДБ', 'CREATE TABLE `İДОЛЕН_ΣẞȺK` (ID INT)');
        self::assertSame(['iдолен_σẞȺk'], array_keys($schema->snapshot('дб')['tables']));
        self::assertSame(['ID'], $schema->getTable('дб', 'İдолен_σẞȺk')->getColumnNames());
        $schema->apply('дб', 'RENAME TABLE `iдолен_σẞȺk` TO `ＴЕСТ`');
        self::assertTrue($schema->hasTable('ДБ', 'ｔест'));
    }

    public function testModeTwoCannotBeSilentlyTreatedAsZeroOrOne(): void
    {
        $checkpoint = new Checkpoint('source', 'shop', 'log', 4, [], ['collation' => 'latin1_bin', 'tables' => []], 2);
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('lower_case_table_names=2');
        SchemaRepository::fromCheckpoint($checkpoint);
    }

    public static function incompleteMetadata(): Generator
    {
        yield '缺少库排序规则' => [[], '快照缺少库默认排序规则'];
        yield '缺少表定义' => [['collation' => 'latin1_bin', 'tables' => []], '快照缺少表定义'];
        yield '缺少表排序规则' => [
            ['collation' => 'latin1_bin', 'tables' => ['orders' => ['primaryKey' => []]]], '快照缺少表默认排序规则',
        ];
        yield '缺少有序主键' => [
            ['collation' => 'latin1_bin', 'tables' => ['orders' => ['collation' => 'latin1_bin']]], '快照缺少有序主键定义',
        ];
    }

    #[DataProvider('incompleteMetadata')]
    public function testIncompleteSnapshotCannotReplaceExistingSchema(array $metadata, string $reason): void
    {
        $schema = OrdersSchema::create();
        $before = $schema->snapshot('shop');
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage($reason);
        try {
            $schema->load('shop', $before['tables'], $metadata);
        } finally {
            self::assertSame($before, $schema->snapshot('shop'));
        }
    }

    public function testCaseCollisionCannotReplaceAnExistingDatabase(): void
    {
        $schema = new SchemaRepository(true);
        $schema->apply('shop', 'CREATE TABLE existing (id INT PRIMARY KEY)');
        $before = $schema->snapshot('shop');
        $columns = $before['tables']['existing'];
        $definition = $before['metadata']['tables']['existing'];
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('载入结构时表名冲突：shop.orders');
        try {
            $schema->load('SHOP', ['Orders' => $columns, 'orders' => $columns], [
                'collation' => 'latin1_bin',
                'tables' => ['Orders' => $definition, 'orders' => $definition],
            ]);
        } finally {
            self::assertSame($before, $schema->snapshot('shop'));
        }
    }

    public function testCaseSensitiveLookupDistinguishesTablesAndRejectsMissingName(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE Orders (a INT)');
        $schema->apply('db', 'CREATE TABLE orders (b INT)');
        $copy = $schema->snapshot('db');
        $schema->load('db', $copy['tables'], $copy['metadata']);
        self::assertSame(['a'], $schema->getTable('db', 'Orders')->getColumnNames());
        self::assertSame(['b'], $schema->getTable('db', 'orders')->getColumnNames());
        self::assertFalse($schema->hasTable('db', 'ORDERS'));
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('表不存在：db.ORDERS');
        $schema->getTable('db', 'ORDERS');
    }

    public function testSnapshotRejectsMissingDatabaseAfterNormalization(): void
    {
        $schema = new SchemaRepository(true);
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('数据库不存在：shop');
        $schema->snapshot('SHOP');
    }

    public function testFailedCrossDatabaseRenamePreservesBothDatabases(): void
    {
        $schema = OrdersSchema::create();
        $schema->apply('archive', 'CREATE TABLE history (id INT)');
        $shop = $schema->snapshot('shop');
        $archive = $schema->snapshot('archive');
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('表不存在：archive.missing');
        try {
            $schema->apply('shop', 'RENAME TABLE orders TO archive.moved, archive.missing TO orders');
        } finally {
            self::assertSame($shop, $schema->snapshot('shop'));
            self::assertSame($archive, $schema->snapshot('archive'));
        }
    }

    public function testSameStatementResolvesAgainstDifferentTablesWithoutMutation(): void
    {
        $stmt = DdlParser::parse("ALTER TABLE t ADD v VARCHAR(12), ADD e ENUM(X'C3A9','z')");
        $schema = new SchemaRepository();
        foreach (['utf8mb4' => 'é', 'latin1' => 'Ã©'] as $charset => $first) {
            $schema->apply($charset, "CREATE TABLE t (id INT) DEFAULT CHARSET={$charset}");
            $schema->applyStatement($charset, $stmt);
            $table = $schema->getTable($charset, 't');
            self::assertSame($charset, $table->columns()[1]->charset);
            self::assertSame([$first, 'z'], $table->columns()[2]->columnType->members);
        }
        self::assertNull($stmt->operations[0]->subject->collation);
        self::assertTrue($stmt->operations[1]->subject->type->members[0]->hexadecimal);
    }

    public function testFailureDuringPublicationCannotLeakPartialChanges(): void
    {
        $r = new SchemaRepository();
        $r->apply('db', 'CREATE TABLE t (id INT PRIMARY KEY)');
        $r->apply('db', 'CREATE TABLE occupied (v INT)');
        $before = $r->getTable('db', 't');
        $stmt = DdlParser::parse('ALTER TABLE t ADD v INT, RENAME TO occupied');
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('目标表已经存在：db.occupied');
        try {
            $r->applyStatement('db', $stmt);
        } finally {
            self::assertSame($before, $r->getTable('db', 't'));
            self::assertSame(['id'], $before->getColumnNames());
        }
    }

    public function testOnlyLastAlterRenameIsApplied(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE t (id INT PRIMARY KEY)');
        $schema->apply('db', 'CREATE TABLE occupied (z INT)');
        $occupied = $schema->getTable('db', 'occupied');
        $schema->apply('db', 'ALTER TABLE t RENAME TO occupied, ADD x INT, RENAME TO t');
        self::assertSame(['id','x'], $schema->getTable('db', 't')->getColumnNames());
        $schema->apply('db', 'ALTER TABLE t RENAME TO tmp, RENAME TO occupied, RENAME TO archive.done');
        self::assertFalse($schema->hasTable('db', 'tmp'));
        self::assertFalse($schema->hasTable('db', 't'));
        self::assertSame($occupied, $schema->getTable('db', 'occupied'));
        self::assertSame(['id'], $schema->getTable('archive', 'done')->getPrimaryKey());
        $schema->apply('db', 'RENAME TABLE archive.done TO tmp, tmp TO t');
        self::assertSame(['id','x'], $schema->getTable('db', 't')->getColumnNames());
    }

    public function testConflictingFinalTargetLeavesNoIntermediateTable(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE t (id INT)');
        $schema->apply('db', 'CREATE TABLE occupied (z INT)');
        $before = $schema->snapshot('db');
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('目标表已经存在：db.occupied');
        try {
            $schema->apply('db', 'ALTER TABLE t ADD v INT, RENAME TO tmp, RENAME TO occupied');
        } finally {
            self::assertSame($before, $schema->snapshot('db'));
        }
    }

    public function testDatabaseCollationChangesOnlyAffectNewTables(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('', 'CREATE DATABASE shop DEFAULT CHARACTER SET latin1');
        $schema->apply('shop', 'CREATE TABLE base (name VARCHAR(8))');
        $schema->apply('shop', 'ALTER DATABASE CHARACTER SET utf8mb4 COLLATE utf8mb4_bin');
        $schema->apply('shop', 'CREATE TABLE more (name VARCHAR(8))');
        self::assertSame('latin1_swedish_ci', $schema->getTable('shop', 'base')->collation);
        self::assertSame('utf8mb4_bin', $schema->getTable('shop', 'more')->collation);
        $schema->apply('', 'DROP DATABASE shop');
        self::assertFalse($schema->hasTable('shop', 'base'));
    }

    public function testVersionAndModeBelongToOneEvent(): void
    {
        $r = new SchemaRepository();
        $r->apply('shop', 'CREATE TABLE t (a INT, b INT /*!80023 INVISIBLE */)', 80022);
        $r->apply('shop', 'ALTER TABLE t ADD c INT /*!80023 INVISIBLE */', 80023);
        $r->apply('shop', '/*!90000 ALTER TABLE t DROP a */', 80400);
        $r->apply('shop', "ALTER TABLE t ADD f INT /*!80000 COMMENT 'a;b' */ /*!080023 INVISIBLE */", 80413);
        $r->apply('shop', 'ALTER TABLE t ADD g INT /*!80023INVISIBLE*/', 80046);
        $table = $r->getTable('shop', 't');
        self::assertSame(['a', 'b', 'c', 'f', 'g'], $table->getColumnNames());
        self::assertSame('INVISIBLE', $table->getColumn('f')['EXTRA']);
        self::assertSame('INVISIBLE', $table->getColumn('g')['EXTRA']);
        self::assertSame('', $table->getColumn('b')['EXTRA']);
        self::assertSame('INVISIBLE', $table->getColumn('c')['EXTRA']);
        $r->apply('shop', 'ALTER TABLE "t" ADD "q" REAL', sqlMode: 'ANSI_QUOTES,REAL_AS_FLOAT');
        $r->apply('shop', "ALTER TABLE t ADD v ENUM('a\\nb')", sqlMode: 'NO_BACKSLASH_ESCAPES');
        $r->apply('shop', "ALTER TABLE t ADD d REAL, ADD w ENUM('a\\nb')");
        $table = $r->getTable('shop', 't');
        self::assertSame('float', $table->getColumn('q')['COLUMN_TYPE']);
        self::assertSame('double', $table->getColumn('d')['COLUMN_TYPE']);
        self::assertSame("enum('a\\\\nb')", $table->getColumn('v')['COLUMN_TYPE']);
        self::assertSame("enum('a\\nb')", $table->getColumn('w')['COLUMN_TYPE']);
    }

    public function testLikeAndCrossDatabaseRenamePreserveSource(): void
    {
        $schema = OrdersSchema::create();
        $schema->apply('shop', OrdersSchema::ALTER);
        $original = $schema->snapshot('shop');
        $schema->apply('shop', 'CREATE TABLE archive.copy LIKE shop.orders');
        $schema->apply('shop', 'ALTER TABLE archive.copy DROP title');
        self::assertSame($original, $schema->snapshot('shop'));
        $schema->apply('shop', 'RENAME TABLE archive.copy TO shop.temp, shop.temp TO archive.done');
        self::assertTrue($schema->hasTable('archive', 'done'));
        self::assertFalse($schema->hasTable('shop', 'temp'));
    }

    public function testTablespaceOperationsLeaveTheStructureIntact(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('test', 'CREATE TABLE t (id INT)');
        $state = $schema->snapshot('test');
        foreach (['IMPORT TABLESPACE', 'IMPORT PARTITION p0,p1 TABLESPACE', 'IMPORT PARTITION ALL TABLESPACE'] as $action) {
            $schema->apply('test', "ALTER TABLE t {$action}");
            self::assertSame($state, $schema->snapshot('test'));
        }
    }

    public function testMultiStatementCommentCannotPublishTheFirstChange(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('test', 'CREATE TABLE t (id INT, a INT, b INT)');
        $state = $schema->snapshot('test');
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage('每次只能应用一条 DDL');
        try {
            $schema->apply('test', '/*!80000 ALTER TABLE t DROP a; ALTER TABLE t DROP b */', 80413);
        } finally {
            self::assertSame($state, $schema->snapshot('test'));
        }
    }

    #[TestWith(['RENAME TABLE orders TO moved, missing TO orders'])]
    #[TestWith(['DROP TABLE orders, missing'])]
    #[TestWith(['ALTER TABLE orders ADD extra INT, DROP absent'])]
    #[TestWith(['ALTER TABLE orders ADD x INT /*!80000 INVISIBLE */'])]
    public function testFailedStatementLeavesSchemaUntouched(string $ddl): void
    {
        $schema = OrdersSchema::create();
        $schema->apply('shop', OrdersSchema::ALTER);
        $original = $schema->snapshot('shop');
        $table = $schema->getTable('shop', 'orders');

        $this->expectException(SchemaException::class);
        try {
            $schema->apply('shop', $ddl);
        } finally {
            self::assertSame($original, $schema->snapshot('shop'));
            self::assertSame($table, $schema->getTable('shop', 'orders'));
        }
    }
}
