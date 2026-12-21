<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;

final class DdlDeliveryTest extends SubscriptionTestCase
{
    #[TestWith(['TRUNCATE TABLE test.orders', ['orders', 'staging']])]
    #[TestWith(['ALTER TABLE test.orders TRUNCATE PARTITION p0', ['orders', 'staging']])]
    #[TestWith(['ALTER TABLE test.orders DROP PARTITION p0', ['orders', 'staging']])]
    #[TestWith(['ALTER TABLE test.orders EXCHANGE PARTITION p0 WITH TABLE staging WITHOUT VALIDATION', ['orders', 'staging']])]
    #[TestWith(['DROP TABLE test.orders', ['staging']])]
    #[TestWith(['DROP DATABASE test', []])]
    public function testDdlFailureAndRetry(string $sql, array $remaining): void
    {
        $this->session->run($this->initial, [
            self::query(400, 'CREATE TABLE orders (id INT PRIMARY KEY) PARTITION BY RANGE(id)
                (PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN MAXVALUE)'),
            self::query(500, 'CREATE TABLE staging (id INT PRIMARY KEY)'),
        ], $this->store, static fn(Transaction $tx) => self::assertTrue($tx->isDdl()));
        $before = $this->store->load();
        $events = [self::query(700, $sql)];
        $failure = new RuntimeException('下游尚未完成');
        try {
            (new SubscriptionSession())->run($before, $events, $this->store,
                static function (Transaction $tx) use (&$failed, $failure): void {
                    $failed = $tx;
                    throw $failure;
                });
            self::fail('DDL 必须交付');
        } catch (RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($before, $this->store->load());
        (new SubscriptionSession())->run($this->store->load(), $events, $this->store,
            static function (Transaction $tx) use ($failed, $sql): void {
                self::assertEquals($failed, $tx);
                self::assertTrue($tx->isCommitted());
                self::assertCount(1, $tx->getEvents());
                $ddl = $tx->getEvents()[0];
                self::assertSame(EventType::DDL, $ddl->getType());
                self::assertSame($sql, $ddl->getSql());
                if (str_contains($sql, 'EXCHANGE')) {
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
            });
        $saved = $this->store->load();
        self::assertSame(700, $saved->position);
        self::assertSame($remaining, array_keys($saved->tables));
        self::assertSame(!$remaining, $saved->schemaMetadata['dropped'] ?? false);
    }

    #[TestWith(['archive.orders', 'test.staging'])]
    #[TestWith(['archive.orders', 'staging'])]
    #[TestWith(['test.orders', 'archive.staging'])]
    public function testCrossDatabaseExchangeCannotAdvance(string $table, string $other): void
    {
        try {
            $this->consume([self::query(400, "ALTER TABLE {$table} EXCHANGE PARTITION p0 WITH TABLE {$other}")]);
            self::fail('不能忽略跨订阅库分区交换');
        } catch (BinlogException $error) {
            self::assertStringContainsString('跨订阅库的 EXCHANGE PARTITION', $error->getMessage());
        }
        self::assertEquals($this->initial, $this->store->load());
    }

    public function testForeignExchangeOnlyConfirmsPosition(): void
    {
        $this->consume([self::query(400, 'ALTER TABLE archive.orders EXCHANGE PARTITION p0 WITH TABLE archive.staging')]);
        self::assertSame([400], $this->writes());
    }

    public function testExchangeRequiresBothHistoricalTables(): void
    {
        $this->session->run($this->initial, [self::query(300, 'CREATE TABLE orders (id INT)')],
            $this->store, static fn(Transaction $tx) => self::assertTrue($tx->isDdl()));
        $this->initial = $this->store->load();
        try {
            $this->consume([self::query(500, 'ALTER TABLE orders EXCHANGE PARTITION p0 WITH TABLE staging')]);
            self::fail('缺少交换表时应停止');
        } catch (BinlogException $error) {
            self::assertStringContainsString('test.staging', $error->getMessage());
        }
        self::assertEquals($this->initial, $this->store->load());
    }

    public function testSpatialReferenceSystemDoesNotHideIndexChanges(): void
    {
        $srs = "CREATE SPATIAL REFERENCE SYSTEM 100000 NAME 'Custom WGS 84'
            DEFINITION 'GEOGCS[\"Custom WGS 84\",DATUM[\"WGS_1984\",SPHEROID[\"WGS 84\",6378137,298.257223563]],
            PRIMEM[\"Greenwich\",0],UNIT[\"degree\",0.0174532925199433],AXIS[\"Lat\",NORTH],AXIS[\"Lon\",EAST]]'";
        self::assertNull(DdlParser::parseQuery($srs, 80400, ''));
        $this->session->run($this->initial, [
            self::query(300, 'CREATE TABLE t (id INT)'),
            self::query(500, 'CREATE TABLE geo (a INT, pt POINT NOT NULL SRID 4326, body TEXT) ENGINE=InnoDB'),
        ], $this->store, static fn(Transaction $tx) => self::assertTrue($tx->isDdl()));
        $ends = [];
        (new SubscriptionSession())->run($this->store->load(), [
            self::query(900, $srs), self::query(1000, 'BEGIN'),
            ...self::insert(1100, 't', 9), self::query(1200, 'COMMIT'),
            self::query(1300, 'CREATE SPATIAL INDEX sx ON test.geo(pt)'),
            self::query(1400, 'CREATE UNIQUE INDEX uq ON test.geo(a)'),
            self::query(1500, 'CREATE FULLTEXT INDEX ft ON test.geo(body)'),
        ], $this->store, static function (Transaction $tx) use (&$ends): void {
            if (!$ends) {
                self::assertSame(['id' => 9], $tx->getEvents()[0]->getAfter());
            } else {
                self::assertTrue($tx->isDdl());
            }
            $ends[] = $tx->getEndPosition();
        });
        self::assertSame([1200, 1300, 1400, 1500], $ends);
        $schema = SchemaRepository::fromCheckpoint($this->store->load());
        $indexes = $schema->getTable('test', 'geo')->getIndexes();
        self::assertSame('SPATIAL', $indexes['sx']['type']);
        self::assertSame(['pt'], $indexes['sx']['columns']);
        self::assertTrue($indexes['uq']['unique']);
        self::assertSame(['a'], $indexes['uq']['columns']);
        self::assertSame('FULLTEXT', $indexes['ft']['type']);
        self::assertSame(['body'], $indexes['ft']['columns']);
    }
}
