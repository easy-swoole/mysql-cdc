<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;

final class DdlDeliveryTest extends SubscriptionTestCase
{
    /** S423、S424。头和基表分开统计，交付的 DDL 即使零结构写入也立即确认。 */
    public function testOnlyChangedDefinitionsAndHeadersAreWritten(): void
    {
        $this->session->subscribe($this->initial, [
            $this->query('CREATE TABLE t (id INT PRIMARY KEY, code VARCHAR(20))'),
            $this->query('CREATE VIEW v AS SELECT 1'), $this->query('CREATE VIEW w AS SELECT 2'),
        ], $this->store);
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec("CREATE TABLE changes(kind TEXT);
            CREATE TRIGGER header AFTER UPDATE OF schema_json ON cdc_checkpoint
            BEGIN INSERT INTO changes VALUES('header'); END");
        foreach (['INSERT', 'UPDATE', 'DELETE'] as $action) {
            $db->exec("CREATE TRIGGER track_{$action} AFTER {$action} ON cdc_schema
                BEGIN INSERT INTO changes VALUES('{$action}'); END");
        }
        $queries = [
            'ALTER TABLE t ADD INDEX ix(code(08)), ALGORITHM=INPLACE, LOCK=NONE',
            "ALTER TABLE t COMMENT='test', AUTO_INCREMENT=99",
            'DROP TABLE IF EXISTS missing', 'DROP TABLE IF EXISTS v',
            'ALTER DATABASE test COLLATE utf8mb4_0900_ai_ci',
        ];
        $events = array_map($this->query(...), $queries);
        $received = [];
        $this->session->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$received): void {
                $event = $tx->getEvents()[0];
                $received[] = $event->getSql();
                foreach ($event->getSchemaChanges() as $change) {
                    self::assertSame($change->beforeSchema, $change->afterSchema);
                    self::assertFalse($change->hasStructureChange());
                }
            }));
        self::assertSame($queries, $received);
        self::assertSame(array_column($events, 'nextPosition'), array_slice($this->writes(), -count($events)));
        self::assertSame([], $db->query('SELECT kind FROM changes')->fetchAll(PDO::FETCH_COLUMN));

        $this->session->subscribe($this->store->load(), [
            $this->query('RENAME TABLE v TO tmp, tmp TO v'),
            $this->query('CREATE VIEW extra AS SELECT 3'),
            $this->query('ALTER DATABASE test COLLATE utf8mb4_bin'),
            $this->query('ALTER TABLE t ADD INDEX ix2(id), ADD n INT, ALGORITHM=INPLACE'),
            $this->query('ALTER TABLE t RENAME TO t2'),
        ], $this->store, new SubscriptionOptions(static function (Transaction $tx): void {
            $change = $tx->getEvents()[0]->getSchemaChanges()[0] ?? null;
            if ($change?->afterTable === 't2') {
                self::assertSame($change->beforeSchema, $change->afterSchema);
                self::assertTrue($change->hasStructureChange());
            }
        }));
        self::assertSame(['header', 'header', 'UPDATE', 'DELETE', 'INSERT'],
            $db->query('SELECT kind FROM changes ORDER BY rowid')->fetchAll(PDO::FETCH_COLUMN));
        $saved = $this->store->load();
        self::assertSame(['id', 'code', 'n'], array_column($saved->tables['t2'], 'COLUMN_NAME'));
        self::assertSame('utf8mb4_bin', $saved->schemaMetadata['collation']);
        self::assertTrue($saved->schemaMetadata['views']['v']);
    }

    #[TestWith(['ALTER TABLE test.orders ADD INDEX ix (id)', ['orders', 'staging']])]
    #[TestWith(['ALTER TABLE test.orders RENAME INDEX k TO k2', ['orders', 'staging']])]
    #[TestWith(['ALTER TABLE test.orders DROP INDEX k', ['orders', 'staging']])]
    #[TestWith(['CREATE TABLE IF NOT EXISTS test.orders (other INT)', ['orders', 'staging']])]
    #[TestWith(['TRUNCATE TABLE test.orders', ['orders', 'staging']])]
    #[TestWith(['ALTER TABLE test.orders TRUNCATE PARTITION p0', ['orders', 'staging']])]
    #[TestWith(['ALTER TABLE test.orders DROP PARTITION p0', ['orders', 'staging']])]
    #[TestWith(['ALTER TABLE test.orders EXCHANGE PARTITION p0 WITH TABLE staging WITHOUT VALIDATION', ['orders', 'staging']])]
    #[TestWith(['DROP TABLE test.orders', ['staging']])]
    #[TestWith(['DROP DATABASE test', []])]
    public function testDdlFailureAndRetry(string $sql, array $remaining): void
    {
        $this->session->subscribe($this->initial, [
            $this->query('CREATE TABLE orders (id INT PRIMARY KEY, KEY k(id)) PARTITION BY RANGE(id)
                (PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN MAXVALUE)'),
            $this->query('CREATE TABLE staging (id INT PRIMARY KEY)'),
        ], $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $before = $this->store->load();
        $events = [$this->query($sql)];
        $failure = new RuntimeException('下游尚未完成');
        try {
            (new SubscriptionSession())->subscribe($before, $events, $this->store,
                new SubscriptionOptions(static function (Transaction $tx) use (&$failed, $failure): void {
                    $failed = $tx;
                    throw $failure;
                }));
            self::fail('DDL 必须交付');
        } catch (RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($before, $this->store->load());
        (new SubscriptionSession())->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use ($failed, $sql): void {
                self::assertEquals($failed, $tx);
                self::assertTrue($tx->isCommitted());
                self::assertCount(1, $tx->getEvents());
                $ddl = $tx->getEvents()[0];
                self::assertSame(EventType::DDL, $ddl->getType());
                self::assertSame($sql, $ddl->getSql());
                self::assertCount(1, $ddl->getDdlOperations());
                $action = $ddl->getDdlOperations()[0];
                self::assertSame('test', $action->database);
                foreach ($ddl->getSchemaChanges() as $change) {
                    self::assertSame(str_starts_with($sql, 'DROP '), $change->hasStructureChange());
                }
                if (str_contains($sql, 'EXCHANGE')) {
                    self::assertSame('EXCHANGE_PARTITION', $action->type->name);
                    self::assertSame('orders', $action->table);
                    self::assertSame(['p0'], $action->partitions);
                    self::assertSame('test', $action->exchangeDatabase);
                    self::assertSame('staging', $action->exchangeTable);
                    self::assertNull($ddl->getTable());
                    $changes = $ddl->getSchemaChanges();
                    self::assertSame(['orders', 'staging'], array_column($changes, 'beforeTable'));
                    self::assertSame(['p0', null], array_column($changes, 'partition'));
                    foreach ($changes as $change) {
                        self::assertSame('test', $change->beforeDatabase);
                        self::assertSame('test', $change->afterDatabase);
                        self::assertSame($change->beforeTable, $change->afterTable);
                        self::assertSame($change->beforeSchema, $change->afterSchema);
                    }
                }
            }));
        $saved = $this->store->load();
        self::assertSame($this->position, $saved->position);
        if (str_contains($sql, 'INDEX')) {
            self::assertSame($before->tables, $saved->tables);
            self::assertSame($before->schemaMetadata, $saved->schemaMetadata);
        }
        self::assertSame($remaining, array_keys($saved->tables));
        self::assertSame(!$remaining, $saved->schemaMetadata['dropped'] ?? false);
    }

    #[TestWith(['archive.orders', 'test.staging'])]
    #[TestWith(['archive.orders', 'staging'])]
    #[TestWith(['test.orders', 'archive.staging'])]
    public function testCrossDatabaseExchangeCannotAdvance(string $table, string $other): void
    {
        try {
            $this->consume([$this->query("ALTER TABLE {$table} EXCHANGE PARTITION p0 WITH TABLE {$other}")]);
            self::fail('不能忽略跨订阅库分区交换');
        } catch (BinlogException $error) {
            self::assertStringContainsString('跨订阅库的 EXCHANGE PARTITION', $error->getMessage());
        }
        self::assertEquals($this->initial, $this->store->load());
    }

    public function testForeignExchangeOnlyConfirmsPosition(): void
    {
        $this->consume([$this->query('ALTER TABLE archive.orders EXCHANGE PARTITION p0 WITH TABLE archive.staging')]);
        self::assertSame([$this->position], $this->writes());
    }

    public function testExchangeRequiresBothHistoricalTables(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE orders (id INT)')],
            $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $this->initial = $this->store->load();
        try {
            $this->consume([$this->query('ALTER TABLE orders EXCHANGE PARTITION p0 WITH TABLE staging')]);
            self::fail('缺少交换表时应停止');
        } catch (BinlogException $error) {
            self::assertStringContainsString('test.staging', $error->getMessage());
        }
        self::assertEquals($this->initial, $this->store->load());
    }

    #[TestWith([0])]
    #[TestWith([1])]
    #[TestWith([2])]
    #[TestWith([100])]
    public function testDropDatabaseHasNoSingleTableEvenWhenOnlyOneRemains(int $count): void
    {
        $schema = new SchemaRepository();
        $schema->apply('test', 'CREATE DATABASE test');
        for ($i = 0; $i < $count; ++$i) {
            $schema->apply('test', "CREATE TABLE t{$i} (id INT)");
        }
        $snapshot = $schema->snapshot('test');
        $before = new Checkpoint('source', 'test', 'log.1', 157, $snapshot['tables'], $snapshot['metadata'],
            0);
        $this->store->initialize($before, true);
        $events = [$this->query('DROP DATABASE test')];
        $failure = new RuntimeException('删库回调失败');
        try {
            $this->session->subscribe($before, $events, $this->store,
                new SubscriptionOptions(static fn() => throw $failure));
            self::fail('删库必须交付');
        } catch (RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($before, $this->store->load());
        (new SubscriptionSession())->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use ($before): void {
                self::assertCount(1, $tx->getEvents());
                $event = $tx->getEvents()[0];
                self::assertSame('test', $event->getDatabase());
                self::assertNull($event->getTable());
                self::assertNull($event->getSchema());
                self::assertSame(array_keys($before->tables), array_column($event->getSchemaChanges(), 'beforeTable'));
                foreach ($event->getSchemaChanges() as $change) {
                    self::assertSame(['id'], $change->beforeSchema->getColumnNames());
                    self::assertNull($change->afterTable);
                    self::assertNull($change->afterSchema);
                }
            }));
        $after = $this->store->load();
        self::assertSame($this->position, $after->position);
        self::assertSame([], $after->tables);
        self::assertTrue($after->schemaMetadata['dropped']);
    }

    #[TestWith(['DROP TABLE t', 't'])]
    #[TestWith(['DROP TABLE archive.u, test.t', null])]
    #[TestWith(['RENAME TABLE archive.u TO archive.v, test.t TO test.z', null])]
    #[TestWith(['RENAME TABLE t TO z', 'z'])]
    public function testSingleTableComesFromOriginalStatement(string $sql, ?string $table): void
    {
        $this->session->subscribe($this->initial, [$first = $this->query('CREATE TABLE t (id INT)'), $this->query($sql)],
            $this->store,
            new SubscriptionOptions(function (Transaction $tx) use ($table): void {
                if ($tx->getEndPosition() === $this->position) {
                    $event = $tx->getEvents()[0];
                    self::assertCount(1, $event->getSchemaChanges());
                    self::assertSame($table, $event->getTable());
                    self::assertSame($table === null ? null : ['id'], $event->getSchema()?->getColumnNames());
                }
            }));
        self::assertSame([$first->nextPosition, $this->position], $this->writes());
        self::assertArrayHasKey('collation', $this->store->load()->schemaMetadata);
    }

    public function testPartitionIdentifierPreservesSpellingWithFoldedTableNames(): void
    {
        $initial = new Checkpoint('source', 'test', 'log.1', 157, [], $this->initial->schemaMetadata,
            1);
        $this->store->initialize($initial, true);
        $this->session->subscribe($initial, [
            $this->query('CREATE TABLE Orders (id INT) PARTITION BY HASH(id) (PARTITION Part_A)'),
            $this->query('CREATE TABLE Staging (id INT)'),
            $this->query('ALTER TABLE Test.Orders EXCHANGE PARTITION `Part_A` WITH TABLE Test.Staging'),
        ], $this->store,
            new SubscriptionOptions(function (Transaction $tx): void {
                if ($tx->getEndPosition() === $this->position) {
                    $changes = $tx->getEvents()[0]->getSchemaChanges();
                    self::assertSame(['orders', 'staging'], array_column($changes, 'beforeTable'));
                    self::assertSame(['test', 'test'], array_column($changes, 'beforeDatabase'));
                    self::assertSame(['Part_A', null], array_column($changes, 'partition'));
                }
            }));
        self::assertSame($this->position, $this->store->load()->position);
    }

    #[TestWith(["ALTER DATABASE test ENCRYPTION = 'Y'", 'utf8mb4_0900_ai_ci'])]
    #[TestWith(["ALTER DATABASE DEFAULT ENCRYPTION = 'Y'", 'utf8mb4_0900_ai_ci'])]
    #[TestWith(["ALTER DATABASE ENCRYPTION = 'Y'", 'utf8mb4_0900_ai_ci'])]
    #[TestWith(["ALTER SCHEMA ENCRYPTION 'N'", 'utf8mb4_0900_ai_ci'])]
    #[TestWith(['ALTER DATABASE test COLLATE utf8mb4_bin', 'utf8mb4_bin'])]
    public function testDatabaseOptionsPreserveExistingColumns(string $sql, string $expected): void
    {
        $events = [$first = $this->query('CREATE TABLE t (v VARCHAR(10))'), $this->query($sql)];
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(function (Transaction $tx) use ($sql): void {
                if ($tx->getEndPosition() === $this->position) {
                    $event = $tx->getEvents()[0];
                    self::assertSame($sql, $event->getSql());
                    self::assertSame('test', $event->getDatabase());
                    self::assertNull($event->getTable());
                    self::assertNull($event->getSchema());
                    self::assertSame([], $event->getSchemaChanges());
                }
            }));
        self::assertSame([$first->nextPosition, $this->position], $this->writes());
        $saved = $this->store->load();
        self::assertSame($expected, $saved->schemaMetadata['collation']);
        self::assertSame('utf8mb4_0900_ai_ci', $saved->tables['t'][0]['COLLATION_NAME']);
    }

    public function testEncryptionCanBeDatabaseName(): void
    {
        $this->consume([$this->query('ALTER DATABASE encryption CHARACTER SET latin1'),
            $this->query('ALTER DATABASE `encryption` COLLATE utf8mb4_bin')]);
        self::assertSame($this->position, $this->store->load()->position);
        self::assertSame($this->initial->schemaMetadata, $this->store->load()->schemaMetadata);
    }

    public function testRenameChainAndAlterUseEachIntermediateDefinition(): void
    {
        $this->session->subscribe($this->initial, [
            $this->query('CREATE TABLE a (id INT, left_v INT)'),
            $this->query('CREATE TABLE b (id INT, right_v INT)'),
        ], $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        (new SubscriptionSession())->subscribe($this->store->load(), [
            $this->query('RENAME TABLE a TO tmp, b TO a, tmp TO b'),
        ], $this->store,
            new SubscriptionOptions(static function (Transaction $tx): void {
                self::assertCount(1, $tx->getEvents());
                $ddl = $tx->getEvents()[0];
                self::assertNull($ddl->getTable());
                $changes = $ddl->getSchemaChanges();
                self::assertSame(['a', 'b', 'tmp'], array_column($changes, 'beforeTable'));
                self::assertSame(['tmp', 'a', 'b'], array_column($changes, 'afterTable'));
                foreach ($changes as $change) {
                    self::assertSame($change->beforeSchema, $change->afterSchema);
                }
                self::assertSame($changes[0]->afterSchema, $changes[2]->beforeSchema);
            }));
        $this->store->close();
        $saved = $this->store->load();
        self::assertSame(['a', 'b'], array_keys($saved->tables));
        self::assertSame(['id', 'right_v'], array_column($saved->tables['a'], 'COLUMN_NAME'));
        self::assertSame(['id', 'left_v'], array_column($saved->tables['b'], 'COLUMN_NAME'));
        (new SubscriptionSession())->subscribe($saved, [
            $this->query('ALTER TABLE b ADD score INT, RENAME TO c'),
        ], $this->store,
            new SubscriptionOptions(static function (Transaction $tx): void {
                $ddl = $tx->getEvents()[0];
                self::assertSame('c', $ddl->getTable());
                [$change] = $ddl->getSchemaChanges();
                self::assertSame('b', $change->beforeTable);
                self::assertSame('c', $change->afterTable);
            }));
        $this->store->close();
        $tables = $this->store->load()->tables;
        self::assertSame(['a', 'c'], array_keys($tables));
        self::assertSame(['id', 'left_v', 'score'], array_column($tables['c'], 'COLUMN_NAME'));
    }

    public function testSpatialReferenceSystemDoesNotHideIndexChanges(): void
    {
        $srs = "CREATE SPATIAL REFERENCE SYSTEM 100000 NAME 'Custom WGS 84'
            DEFINITION 'GEOGCS[\"Custom WGS 84\",DATUM[\"WGS_1984\",SPHEROID[\"WGS 84\",6378137,298.257223563]],
            PRIMEM[\"Greenwich\",0],UNIT[\"degree\",0.0174532925199433],AXIS[\"Lat\",NORTH],AXIS[\"Lon\",EAST]]'";
        $this->session->subscribe($this->initial, [
            $this->query('CREATE TABLE t (id INT)'),
            $this->query('CREATE TABLE geo (a INT, pt POINT NOT NULL SRID 4326, body TEXT) ENGINE=InnoDB'),
        ], $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $ends = [];
        $events = [
            $this->query($srs), $this->query('BEGIN'),
            ...$this->insert('t', 9), $this->query('COMMIT'),
            $this->query('CREATE SPATIAL INDEX sx ON test.geo(pt)'),
            $this->query('CREATE UNIQUE INDEX uq ON test.geo(a)'),
            $this->query('CREATE FULLTEXT INDEX ft ON test.geo(body)'),
        ];
        (new SubscriptionSession())->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$ends): void {
                if (!$ends) {
                    self::assertSame(['id' => 9], $tx->getEvents()[0]->getAfter());
                } else {
                    self::assertTrue($tx->isDdl());
                }
                $ends[] = $tx->getEndPosition();
            }));
        self::assertSame(array_column(array_slice($events, -4), 'nextPosition'), $ends);
        $schema = SchemaRepository::fromCheckpoint($this->store->load());
        $table = $schema->getTable('test', 'geo');
        self::assertSame(['a', 'pt', 'body'], $table->getColumnNames());
        self::assertSame([], $table->getPrimaryKey());
    }
}
