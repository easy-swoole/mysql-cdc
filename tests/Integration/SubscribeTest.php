<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\Exception\TransactionLimitException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Schema\Collation;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Sql;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;

final class SubscribeTest extends MySqlTestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(19010);
        $this->config->setTimeout(3.0);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-subscribe-'));
    }

    protected function tearDown(): void
    {
        $this->removeCheckpoint();
    }

    private function runWithTables(callable $test): void
    {
        $this->runInCoroutine(function () use ($test): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $a = 'sub_' . bin2hex(random_bytes(5));
            $b = $a . '_b';
            try {
                $sql->query("CREATE TABLE {$a} (id INT PRIMARY KEY, n INT)");
                $test($sql, new MysqlCdc($this->config), $a, $b);
            } finally {
                $sql->query('ROLLBACK');
                $sql->query("DROP TABLE IF EXISTS {$a}, {$b}");
                $sql->close();
            }
        });
    }

    /** 每次只确认一个事务，然后重连，检验下一次读取的真实起点。 */
    private static function nextTransaction(MysqlCdc $cdc): Transaction
    {
        $cdc->setOnTransaction(function (Transaction $tx) use ($cdc, &$transaction): void {
            $transaction = $tx;
            $cdc->stop();
        })->subscribe(StartupMode::RESUME);
        $saved = $cdc->getCheckpoint();
        self::assertSame($transaction->getBinlogFile(), $saved->file);
        self::assertSame($transaction->getEndPosition(), $saved->position);
        self::assertSame($transaction->getTimestamp(), $saved->eventTimestamp);
        self::assertSame($transaction->getGtid(), $saved->lastGtid);
        return $transaction;
    }

    public function testRecreateDatabaseUsesWriterCollationAfterRestart(): void
    {
        $this->runInCoroutine(function (): void {
            $sql = new Connection(clone $this->config);
            $sql->connect();
            $db = 'cdc_defaults_' . bin2hex(random_bytes(6));
            try {
                foreach ($sql->query('SELECT ID, COLLATION_NAME FROM information_schema.COLLATIONS') as $row) {
                    self::assertSame($row['COLLATION_NAME'], Collation::name((int) $row['ID']));
                }
                $sql->query("CREATE DATABASE {$db} COLLATE utf8mb4_bin");
                $this->config->setDatabase($db);
                (new MysqlCdc($this->config))->initialize();
                $sql->query("SET SESSION collation_server='utf8mb4_general_ci',
                    SESSION default_collation_for_utf8mb4='utf8mb4_0900_ai_ci'");
                $sql->query("DROP DATABASE {$db}");
                $sql->query("CREATE DATABASE {$db}");
                $sql->query("CREATE TABLE {$db}.t (k VARCHAR(8) PRIMARY KEY)");
                $sql->query("INSERT INTO {$db}.t VALUES ('ABC')");
                $sql->query("DELETE FROM {$db}.t");
                for ($i = 0; $i < 3; ++$i) {
                    self::assertTrue(self::nextTransaction(new MysqlCdc($this->config))->isDdl());
                }
                $saved = SchemaRepository::fromCheckpoint((new MysqlCdc($this->config))->getCheckpoint());
                self::assertSame('utf8mb4_general_ci', $saved->databaseCollation($db));
                self::assertSame('utf8mb4_general_ci', $saved->getTable($db, 't')->collation);
                self::nextTransaction(new MysqlCdc($this->config));
                $delete = self::nextTransaction(new MysqlCdc($this->config));
                self::assertStringContainsString('COLLATE utf8mb4_general_ci', $delete->getEvents()[0]->toSql()->sql);
                $fresh = SchemaRepository::fromCheckpoint((new MysqlCdc($this->config))->reset());
                self::assertEquals($fresh->snapshot($db), $saved->snapshot($db));
            } finally {
                $sql->query("DROP DATABASE IF EXISTS {$db}");
                $sql->close();
            }
        });
    }

    public function testAlternatingWritersMatchFreshSchemaAfterEveryDdl(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $b): void {
            $other = new Connection($this->config);
            $other->connect();
            try {
                $cdc->initialize();
                $sql->query("SET SESSION default_collation_for_utf8mb4='utf8mb4_general_ci',
                    SESSION explicit_defaults_for_timestamp=OFF, SESSION sql_mode=''");
                $other->query("SET SESSION default_collation_for_utf8mb4='utf8mb4_0900_ai_ci',
                    SESSION explicit_defaults_for_timestamp=ON, SESSION sql_mode=''");
                foreach ([
                    [$sql, "CREATE TABLE {$b} (k VARCHAR(12) PRIMARY KEY, ts TIMESTAMP, ts2 TIMESTAMP) CHARSET=utf8mb4"],
                    [$other, "ALTER TABLE {$b} ADD v VARCHAR(8) CHARACTER SET utf8mb4, ADD w TIMESTAMP"],
                    [$sql, "ALTER TABLE {$b} DROP ts"],
                    [$sql, "ALTER TABLE {$b} ADD t TIMESTAMP(3) FIRST"],
                    [$sql, "ALTER TABLE {$b} CHANGE t changed TIMESTAMP AFTER ts2"],
                    [$sql, "ALTER TABLE {$b} MODIFY changed TIMESTAMP FIRST"],
                    [$other, "ALTER TABLE {$b} CONVERT TO CHARACTER SET utf8mb4"],
                    [$sql, "ALTER TABLE {$b} CONVERT TO CHARACTER SET utf8mb4"],
                ] as [$writer, $ddl]) {
                    $writer->query($ddl);
                    self::nextTransaction($cdc);
                    $saved = SchemaRepository::fromCheckpoint($cdc->getCheckpoint())->getTable('cdc_test', $b);
                    $actual = SchemaRepository::fromCheckpoint($cdc->syncSchema())->getTable('cdc_test', $b);
                    self::assertSame($actual->collation, $saved->collation, $ddl);
                    self::assertSame($actual->getColumns(), $saved->getColumns(), $ddl);
                }
            } finally {
                $other->close();
            }
        });
    }

    public function testDdlDefaultsSurviveRestartAndReplay(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $b): void {
            $cdc->initialize();
            $sql->query("SET SESSION default_collation_for_utf8mb4='utf8mb4_general_ci',
                SESSION explicit_defaults_for_timestamp=OFF, SESSION sql_mode=''");
            $sql->query("CREATE TABLE {$b} (k VARCHAR(12) PRIMARY KEY, n INT, ts TIMESTAMP(3),
                later TIMESTAMP NULL) CHARSET=utf8mb4");
            self::nextTransaction($cdc);
            $saved = (new MysqlCdc($this->config))->getCheckpoint();
            $table = SchemaRepository::fromCheckpoint($saved)->getTable('cdc_test', $b);
            self::assertSame('utf8mb4_general_ci', $table->collation);
            self::assertSame('CURRENT_TIMESTAMP(3)', $table->columns()[2]->attributes->onUpdate);
            $sql->query("INSERT INTO {$b} VALUES ('abc', 1, '2020-01-02 03:04:05.123', NULL)");
            $sql->query("UPDATE {$b} SET n=2, ts=ts WHERE k='abc'");
            $resume = new MysqlCdc($this->config);
            self::nextTransaction($resume);
            $update = self::nextTransaction($resume);
            foreach ([1 => $update->toBackEvents(), 2 => $update->getEvents()] as $n => $events) {
                $statement = $events[0]->toSql();
                self::assertStringContainsString('`ts` = `ts`', $statement->sql);
                self::assertStringContainsString('COLLATE utf8mb4_general_ci', $statement->sql);
                $sql->query($statement->toPlainText());
                self::assertSame(1, (int) $sql->query('SELECT ROW_COUNT() AS cnt')[0]['cnt']);
                self::assertSame([['n' => $n, 'ts' => '2020-01-02 03:04:05.123']],
                    $sql->query("SELECT n, ts FROM {$b}"));
            }
            $actual = SchemaRepository::fromCheckpoint($resume->reset())->getTable('cdc_test', $b);
            self::assertSame($actual->getColumns(), $table->getColumns());
        });
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testSpatialBytesSurviveForwardAndReverseReplay(bool $prepared): void
    {
        $this->config->setTransactionBufferBytes(1);
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $table) use ($prepared): void {
            $sql->query("CREATE TABLE {$table} (id INT PRIMARY KEY, p POINT NOT NULL SRID 4326,
                g GEOMETRY, line GEOMETRY, other GEOMETRY, SPATIAL INDEX(p)) ENGINE=InnoDB");
            $read = static fn() => $sql->query("SELECT HEX(p) AS p, HEX(g) AS g, HEX(line) AS l, HEX(other) AS o FROM {$table}");
            $cdc->initialize();
            $sql->query("INSERT INTO {$table} VALUES (1,
                ST_GeomFromText('POINT(121.47 31.23)',4326,'axis-order=long-lat'),
                ST_GeomFromText('POINT(1 2)',0),
                ST_GeomFromText('LINESTRING(1 2,3 4)',4326,'axis-order=long-lat'), NULL)");
            $before = $read();
            $insert = self::nextTransaction($cdc);
            $sql->query("UPDATE {$table} SET p=ST_GeomFromText('POINT(80 30)',4326,'axis-order=long-lat'),
                g=ST_GeomFromText('POINT(14171.01 15181.02)',3857),
                other=ST_GeomFromText('GEOMETRYCOLLECTION EMPTY',4326) WHERE id=1");
            $after = $read();
            $update = self::nextTransaction($cdc);
            $sql->query("DELETE FROM {$table} WHERE id=1");
            $delete = self::nextTransaction($cdc);

            foreach ([
                [$insert->getEvents(), $before], [$update->getEvents(), $after], [$delete->getEvents(), []],
                [$delete->toBackEvents(), $after], [$update->toBackEvents(), $before], [$insert->toBackEvents(), []],
            ] as [$events, $expected]) {
                self::executeStatement($sql, $events[0]->toSql(), $prepared);
                self::assertSame($expected, $read());
            }
            foreach (['g' => 3643, 'l' => 1416] as $column => $code) {
                try {
                    $sql->query("INSERT INTO {$table} (id,p) VALUES (2,UNHEX('{$before[0][$column]}'))");
                    self::fail('目标列应拒绝不匹配的 SRID 或几何类型');
                } catch (\EasySwoole\Mysqli\Exception\Exception $error) {
                    self::assertSame($code, $error->getCode());
                }
            }
            self::assertSame([], $read());
        });
    }

    public function testMemberNumbersSurviveSpillAndSqlReplay(): void
    {
        $this->config->setTransactionBufferBytes(1);
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $table): void {
            $sql->query("ALTER TABLE {$table} ADD s SET('','x'), ADD e ENUM('','x')");
            $sql->query("INSERT INTO {$table} VALUES(7,10,0,2)");
            $cdc->initialize();
            $sql->query("UPDATE {$table} SET n=11, s=1, e=1 WHERE id=7");
            $tx = self::nextTransaction($cdc);
            self::assertTrue($tx->getEvents()->isFileBacked());
            $row = $tx->getEvents()[0];
            self::assertSame('', $row->getBefore()['s']);
            self::assertSame('', $row->getAfter()['s']);
            self::assertSame(['n', 's', 'e'], $row->getChangedColumns());
            foreach ([$tx->toBackEvents()[0], $row] as $i => $event) {
                $sql->query($event->toSql()->toPlainText());
                $values = $sql->query("SELECT n, s+0 AS mask, e+0 AS ordinal FROM {$table} WHERE id=7")[0];
                self::assertSame([10 + $i, $i, 2 - $i], array_map('intval', array_values($values)));
            }
        });
    }

    public function testMissingGtidKeepsOriginalCheckpoint(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc): void {
            $start = $cdc->initialize();
            $missing = $start->serverUuid . ':9223372036854775806';
            try {
                $cdc->seekToGtid($missing);
                self::fail();
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::INVALID_POSITION, $error->reason);
            }
            self::assertEquals($start, $cdc->getCheckpoint());
        });
    }

    public function testIndependentDatabasesShareOnlyTemporaryDirectory(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $first, string $a, string $b): void {
            $database = 'cdc_second_' . bin2hex(random_bytes(6));
            $sql->query("CREATE DATABASE {$database}");
            $path = $this->config->getSqlitePath() . '.other';
            $dir = $path . '.tmp';
            mkdir($dir);
            try {
                $sql->query("CREATE TABLE {$b} LIKE {$a}");
                $sql->query("CREATE TABLE {$database}.{$b} (id INT PRIMARY KEY)");
                $this->config->setTempDir($dir);
                $this->config->setTransactionBufferBytes(1);
                $this->config->setTables([$a]);
                $config = clone $this->config;
                $config->setDatabase($database);
                $config->setTables([$b]);
                $config->setServerId(19017);
                $config->setSqlitePath($path);
                $second = new MysqlCdc($config);
                $first->initialize();
                $second->initialize();
                $sql->query('BEGIN');
                $sql->query("INSERT INTO {$b} VALUES (90,90)");
                $sql->query("INSERT INTO {$a} VALUES (10,10)");
                $sql->query("INSERT INTO {$database}.{$b} VALUES (20)");
                $sql->query('COMMIT');
                foreach ($first->rows(StartupMode::RESUME) as $row) {
                    self::assertSame(10, $row->after['id']);
                    break;
                }
                $first->setOnTransaction(static function (Transaction $tx) use ($first, $second, $dir): void {
                    self::assertSame(1, $tx->getEventCount());
                    $other = self::nextTransaction($second);
                    self::assertSame(1, $other->getEventCount());
                    self::assertSame(20, $other->getEvents()[0]->getAfter()['id']);
                    $second->clear();
                    self::assertNull($second->getCheckpoint());
                    self::assertSame(10, $tx->getEvents()[0]->getAfter()['id']);
                    self::assertSame(['.', '..'], scandir($dir));
                    $first->stop();
                })->subscribe(StartupMode::RESUME);
                self::assertSame('cdc_test', $first->getCheckpoint()->database);
            } finally {
                $sql->query('ROLLBACK');
                $sql->query("DROP DATABASE {$database}");
                $this->removeCheckpoint($path);
                rmdir($dir);
            }
        });
    }

    public function testKilledBatchResumesAfterLastCommittedGroup(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a): void {
            $this->config->setTransactionBufferBytes(1);
            $this->config->setCheckpointBatchSize(3);
            $this->config->setCheckpointInterval(60000);
            $initial = $cdc->initialize();
            for ($id = 1; $id <= 5; ++$id) {
                $sql->query("INSERT INTO {$a} VALUES ({$id}, {$id})");
            }
            $ends = [];
            $this->killSubscriber(function ($output) use (&$ends, $cdc, $initial): void {
                for ($id = 1; $id <= 5; ++$id) {
                    [$received, $ends[$id]] = json_decode((string) fgets($output), true, 512, JSON_THROW_ON_ERROR);
                    self::assertSame($id, $received);
                }
                self::assertEquals(new BinlogPosition($initial->file, $ends[3], $initial->serverUuid),
                    $cdc->getCheckpointPosition());
                self::assertSame($ends[3], $cdc->getCheckpoint()->position);
            }, 5);
            $saved = $cdc->getCheckpoint();
            self::assertSame([$initial->file, $ends[3]], [$saved->file, $saved->position]);
            $seen = [];
            $cdc->setOnTransaction(static function (Transaction $tx) use (&$seen, $cdc, $ends): void {
                self::assertSame($ends[3], $cdc->getCheckpoint()->position);
                $seen[] = $tx->getEvents()[0]->getAfter()['id'];
                if (count($seen) === 2 || end($seen) === 5) {
                    $cdc->stop();
                }
            })->subscribe(StartupMode::RESUME);
            self::assertSame([4, 5], $seen);
            self::assertSame($ends[5], $cdc->getCheckpoint()->position);
            self::assertSame($ends[5], $cdc->getCheckpointPosition()->position);
        });
    }

    public function testLimitRejectsSeekAndSubscribeButAllowsReadOnlyStreams(): void
    {
        $this->config->setMaxTransactionEvents(2);
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a): void {
            if ($sql->query('SELECT @@gtid_mode AS mode')[0]['mode'] !== 'ON') {
                self::markTestSkipped('需要 GTID');
            }
            self::assertNull($cdc->initialize()->lastGtid);
            $start = $cdc->reset();
            self::assertNull($start->lastGtid);
            $sql->query("INSERT INTO {$a} VALUES (1,1),(2,2),(3,3)");
            $sql->query("INSERT INTO {$a} VALUES (4,4)");
            $groups = [];
            foreach ($cdc->events(StartupMode::RESUME) as $event) {
                if ($event->data instanceof \EasySwoole\MysqlCdc\Binlog\Data\Gtid) {
                    $groups[] = $event->data->identifier();
                    if (count($groups) === 2) {
                        break;
                    }
                }
            }
            $count = 0;
            foreach ($cdc->rows(StartupMode::RESUME) as $row) {
                if (++$count === 4) {
                    break;
                }
            }
            self::assertSame(4, $count);
            foreach ([
                static fn() => $cdc->seekToGtid($groups[1]),
                static fn() => $cdc->setOnTransaction(static fn() => self::fail('禁止部分交付'))
                    ->setOnDisconnect(static fn() => self::fail('超限不能重连'))
                    ->subscribe(),
            ] as $run) {
                try {
                    $run();
                    self::fail('应拒绝超限事务');
                } catch (TransactionLimitException $error) {
                    self::assertSame($groups[0], $error->gtid);
                    self::assertSame(3, $error->actual);
                    self::assertEquals($start, $cdc->getCheckpoint());
                }
            }
            $this->config->setMaxTransactionEvents(3);
            self::assertSame($groups[0], $cdc->seekToGtid($groups[1])->lastGtid);
            self::assertSame($groups[1], self::nextTransaction($cdc)->getGtid());
        });
    }

    public function testSeekInOlderFileWithMultipleRotations(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a): void {
            if ($sql->query('SELECT @@gtid_mode AS mode')[0]['mode'] !== 'ON') {
                self::markTestSkipped('需要 GTID');
            }
            $cdc->initialize();
            for ($i = 1; $i <= 6; ++$i) {
                $sql->query("INSERT INTO {$a} VALUES ({$i},{$i})");
                $sql->query('FLUSH BINARY LOGS');
            }
            $groups = [];
            foreach ($cdc->events(StartupMode::RESUME) as $event) {
                if ($event->data instanceof \EasySwoole\MysqlCdc\Binlog\Data\Gtid) {
                    $groups[] = $event->data->identifier();
                    if (count($groups) === 6) {
                        break;
                    }
                }
            }
            self::assertSame($groups[1], $cdc->seekToGtid($groups[2])->lastGtid);
            $third = self::nextTransaction($cdc);
            self::assertSame($groups[2], $third->getGtid());
            self::assertSame(3, $third->getEvents()[0]->getAfter()['id']);
            self::assertSame($groups[3], $cdc->reset(afterGtid: $groups[3])->lastGtid);
            self::assertSame($groups[4], self::nextTransaction($cdc)->getGtid());
        });
    }

    public function testSeekAndResetAcrossDdlAndRotation(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a): void {
            if ($sql->query('SELECT @@gtid_mode AS mode')[0]['mode'] !== 'ON') {
                self::markTestSkipped('需要 GTID');
            }
            $cdc->initialize();
            $sql->query("INSERT INTO {$a} VALUES (1,10)");
            $initial = self::nextTransaction($cdc);
            $old = $cdc->getCheckpoint();
            $sql->query("ALTER TABLE {$a} RENAME COLUMN n TO price");
            $sql->query('FLUSH BINARY LOGS');
            $sql->query("INSERT INTO {$a} VALUES (2,39)");
            $ids = [];
            foreach ($cdc->events(StartupMode::RESUME) as $event) {
                if ($event->data instanceof \EasySwoole\MysqlCdc\Binlog\Data\Gtid) {
                    $ids[] = $event->data->identifier();
                    if (count($ids) === 2) {
                        break;
                    }
                }
            }
            try {
                $cdc->reset(afterGtid: $initial->getGtid());
                self::fail('后续改名不能跳过');
            } catch (\EasySwoole\MysqlCdc\Exception\BootstrapException $error) {
                self::assertStringContainsString('相关 DDL', $error->getMessage());
            }
            self::assertEquals($old, $cdc->getCheckpoint());
            $before = $cdc->seekToGtid(strtoupper($ids[1]));
            self::assertEquals($before, $cdc->seekToGtid($ids[1]));
            self::assertEquals($before, $cdc->getCheckpoint());
            $tx = self::nextTransaction($cdc);
            self::assertSame(['id' => 2, 'price' => 39], $tx->getEvents()[0]->getAfter());
            self::assertSame($ids[1], $tx->getGtid());
            $cdc->clear();
            $cdc->reset(afterGtid: $ids[0]);
            self::assertSame($ids[1], self::nextTransaction($cdc)->getGtid());
            $saved = $cdc->getCheckpoint();
            try {
                $cdc->seekToGtid($ids[0]);
                self::fail('禁止回退');
            } catch (CheckpointException $error) {
                self::assertEquals($saved, $cdc->getCheckpoint());
            }
        });
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testRefreshAndReplayHistoricalTextKeys(bool $composite): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $b) use ($composite): void {
            $key = $composite ? 'UNIQUE KEY (tenant, k)' : 'PRIMARY KEY (k)';
            $before = ['k' => 'abc', 'n' => '12.30', 'bytes' => '00FF', 'flags' => ''];
            $after = ['k' => 'xyz', 'n' => '44.90', 'bytes' => '00FF', 'flags' => 'a,b'];
            foreach (['utf8mb4_0900_ai_ci', 'utf8mb4_general_ci', 'utf8mb4_unicode_ci', 'utf8mb4_bin',
                'latin1_swedish_ci', 'latin1_bin'] as $collation) {
                $other = $composite ? 'abc' : (str_ends_with($collation, '_bin') ? 'ABC' : 'other');
                $sentinel = ['k' => $other, 'n' => '1.00', 'bytes' => 'AA', 'flags' => 'a'];
                $sql->query("CREATE TABLE {$b} (tenant INT NOT NULL, k VARCHAR(8) COLLATE {$collation} NOT NULL,
                    n DECIMAL(12,2), data VARBINARY(16), flags SET('a','b'), {$key})");
                $sql->query("INSERT INTO {$b} VALUES (2,'{$other}',1,X'AA','a')");
                $start = $cdc->reset();
                $sql->query("INSERT INTO {$b} VALUES (1,'abc',12.3,X'00FF','')");
                $fresh = $cdc->syncSchema();
                self::assertSame($start->position, $fresh->position);
                self::assertSame($start->file, $fresh->file);
                $insert = self::nextTransaction($cdc);
                $sql->query("UPDATE {$b} SET k='xyz', n=44.9, flags='a,b' WHERE tenant=1 AND k='abc'");
                $update = self::nextTransaction($cdc);
                foreach ([true, false] as $prepared) {
                    foreach ([$update->toBackEvents(), $insert->toBackEvents(),
                        $insert->getEvents(), $update->getEvents()] as $step => $events) {
                        $locator = $composite ? ['tenant', 'k'] : null;
                        self::executeStatement($sql, $events[0]->toSql($locator), $prepared);
                        $rows = $sql->query("SELECT k,n,HEX(data) AS bytes, flags FROM {$b} ORDER BY tenant");
                        self::assertSame(match ($step) {
                            1 => [$sentinel],
                            3 => [$after, $sentinel],
                            default => [$before, $sentinel],
                        }, $rows);
                    }
                }
                $sql->query("DROP TABLE {$b}");
            }
        });
    }

    private static function executeStatement(Connection $sql, Sql $statement, bool $prepared): void
    {
        if (!$prepared) {
            $sql->query($statement->toPlainText());
            return;
        }
        $stmt = $sql->prepare($statement->sql);
        try {
            $stmt->execute($statement->parameters);
        } finally {
            $stmt->close();
        }
    }

    #[TestWith([53, '9007199254740990', '9007199254740991'])]
    #[TestWith([54, '9007199254740992', '9007199254740993'])]
    #[TestWith([64, '9223372036854775808', '9223372036854775809'])]
    #[TestWith([64, '18446744073709551614', '18446744073709551615'])]
    public function testExactSetLocator(int $width, string $neighbor, string $target): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $b) use ($width, $neighbor, $target): void {
            $members = implode(',', array_map(static fn($i) => "'m{$i}'", range(1, $width)));
            $key = $width === 64 ? 'PRIMARY KEY (s)' : 'PRIMARY KEY (p(3)), UNIQUE KEY ux(tenant,s) INVISIBLE';
            $sql->query("CREATE TABLE {$b} (p VARCHAR(8) NOT NULL, tenant INT NOT NULL, s SET({$members}) NOT NULL, n INT, u BIGINT UNSIGNED, bits BIT(64), {$key})");
            $sql->query("INSERT INTO {$b} VALUES ('aaa',1,{$neighbor},1,0,0),('bbb',1,{$target},2,{$target},{$target})"
                . ($width === 64 ? '' : ",('ccc',2,{$target},3,0,0)"));
            $read = static fn() => $sql->query("SELECT p, CAST(s AS UNSIGNED) AS mask_value, n, u, HEX(bits) AS raw_bits FROM {$b} ORDER BY p");
            $initial = $read();
            self::assertSame([$neighbor, $target], array_slice(array_map('strval', array_column($initial, 'mask_value')), 0, 2));
            $cdc->initialize();
            $sql->query("UPDATE {$b} SET n=22 WHERE p='bbb'");
            $changed = $read();
            $update = self::nextTransaction($cdc);
            $sql->query("DELETE FROM {$b} WHERE p='bbb'");
            $deleted = $read();
            $delete = self::nextTransaction($cdc);
            foreach ([true, false] as $prepared) {
                foreach ([[$delete->toBackEvents(), $changed], [$update->toBackEvents(), $initial],
                    [$update->getEvents(), $changed], [$delete->getEvents(), $deleted]] as [$events, $expected]) {
                    $locator = $width === 64 ? null : ['tenant', 's'];
                    self::executeStatement($sql, $events[0]->toSql($locator), $prepared);
                    self::assertSame($expected, $read());
                }
            }
        });
    }

    public function testClockSampleAndMissingColumns(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $b): void {
            $sql->query("CREATE TABLE {$b} (id INT PRIMARY KEY, ts TIMESTAMP(3), local_time DATETIME(3),
                amount DECIMAL(12,4), payload JSON, note VARCHAR(8) NULL)");
            $initial = $cdc->initialize();
            $sql->query("SET SESSION time_zone = '+08:00'");
            $sql->query("INSERT INTO {$b} VALUES
                (7,'2025-01-01 00:15:00.123','2025-01-01 00:15:00.123',12.3,'null',NULL)");
            $expected = ['id' => 7, 'ts' => '2024-12-31 16:15:00.123', 'local_time' => '2025-01-01 00:15:00.123',
                'amount' => '12.3000', 'payload' => 'null', 'note' => null];
            $tz = date_default_timezone_get();
            try {
                date_default_timezone_set('Asia/Shanghai');
                foreach ($cdc->rows(StartupMode::RESUME) as $row) {
                    self::assertSame($expected, $row->after);
                    break;
                }
                self::assertEquals($initial, $cdc->getCheckpoint());
                date_default_timezone_set('UTC');
                $tx = self::nextTransaction($cdc);
                self::assertCount(1, $tx->getEvents());
                self::assertNull($tx->getEvents()[0]->getBefore());
                self::assertSame($expected, $tx->getEvents()[0]->getAfter());
            } finally {
                date_default_timezone_set($tz);
            }
            $sql->query("UPDATE {$b} SET note='old' WHERE id=7");
            self::nextTransaction($cdc);
            $before = $cdc->getCheckpoint();
            $sql->query('SET SESSION binlog_row_image=MINIMAL');
            $sql->query("UPDATE {$b} SET note=NULL WHERE id=7");
            try {
                self::nextTransaction($cdc);
                self::fail('默认不能确认缺列更新');
            } catch (BinlogException $error) {
                self::assertStringContainsString('行镜像不完整', $error->getMessage());
            }
            self::assertEquals($before, $cdc->getCheckpoint());
            $this->config->setAllowPartialRowImages(true);
            $event = self::nextTransaction($cdc)->getEvents()[0];
            self::assertSame(['id' => 7], $event->getBefore());
            self::assertSame(['note' => null], $event->getAfter());
            self::assertSame(['note'], $event->getChangedColumns());
            self::assertFalse($event->isBeforeImageComplete());
            self::assertFalse($event->isAfterImageComplete());
        });
    }

    public function testCommitGroupsStatementsAndOnlyWritesPositionForDml(): void
    {
        $this->config->setCompress(true);
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $b): void {
            $sql->query("CREATE TABLE {$b} (id INT PRIMARY KEY)");
            $sql->query('SET SESSION binlog_rows_query_log_events=ON');
            $source = $sql->query('SELECT @@global.gtid_mode AS mode, @@server_id AS id')[0];
            $initial = $cdc->initialize();
            $db = new PDO('sqlite:' . $this->config->getSqlitePath());
            foreach (['UPDATE', 'INSERT', 'DELETE'] as $operation) {
                $db->exec("CREATE TRIGGER guard_{$operation} BEFORE {$operation} ON cdc_schema
                    BEGIN SELECT RAISE(ABORT, 'DML 不应重写结构'); END");
            }
            $insert = "INSERT INTO {$a} VALUES (1,10),(2,NULL)";
            $sql->query('BEGIN');
            $sql->query($insert);
            $sql->query("INSERT INTO {$b} VALUES (3)");
            $sql->query("UPDATE {$a} SET n=11 WHERE id=1");
            $sql->query("DELETE FROM {$a} WHERE id=2");
            $sql->query('COMMIT');
            $sql->query('FLUSH BINARY LOGS');
            $sql->query("DELETE FROM {$b} WHERE id=3");

            $transaction = self::nextTransaction($cdc);
            self::assertFalse($transaction->isDdl());
            self::assertSame($initial->file, $transaction->getBinlogFile());
            self::assertSame($initial->position, $transaction->getStartPosition());
            self::assertSame($initial->serverUuid, $transaction->getServerUuid());
            self::assertSame((int) $source['id'], $transaction->getServerId());
            self::assertNotNull($transaction->getXid());
            if ($source['mode'] === 'ON') {
                self::assertMatchesRegularExpression('/^' . $initial->serverUuid . ':\d+$/', $transaction->getGtid());
            } else {
                self::assertNull($transaction->getGtid());
            }
            $events = iterator_to_array($transaction->getEvents());
            self::assertSame([EventType::INSERT, EventType::INSERT, EventType::INSERT, EventType::UPDATE, EventType::DELETE],
                array_map(fn($event) => $event->getType(), $events));
            self::assertSame([$a, $a, $b, $a, $a], array_map(fn($event) => $event->getTable(), $events));
            self::assertSame($insert, $events[1]->getSql());
            self::assertSame(['id'], $events[3]->getPrimaryKey());
            self::assertSame(['n'], $events[3]->getChangedColumns());
            self::assertSame(['id' => 1, 'n' => 10], $events[3]->getBefore());
            self::assertSame(['id' => 1, 'n' => 11], $events[3]->getAfter());
            self::assertSame(['id' => 2, 'n' => null], $events[4]->getBefore());
            self::assertNull($events[4]->getAfter());
            $next = self::nextTransaction($cdc);
            self::assertNotSame($initial->file, $next->getBinlogFile());
            self::assertCount(1, $next->getEvents());
            self::assertSame(['id' => 3], $next->getEvents()[0]->getBefore());
            self::assertSame($initial->tables, $cdc->getCheckpoint()->tables);
        });
    }

    public function testIdleRotationAndStopWithoutAnotherCallback(): void
    {
        $this->config->setTimeout(1.0);
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a): void {
            $initial = $cdc->initialize();
            $sql->query('FLUSH BINARY LOGS');
            $done = new Channel(1);
            Coroutine::create(static function () use ($cdc, $done): void {
                try {
                    $cdc->setOnTransaction(static function () use ($cdc): void {
                        $cdc->stop();
                        self::fail('空闲停止后不能再交付下一笔事务');
                    })->subscribe();
                    $done->push(true);
                } catch (\Throwable $error) {
                    $done->push($error);
                }
            });
            $deadline = microtime(true) + 3;
            do {
                Coroutine::sleep(0.02);
                $saved = $cdc->getCheckpoint();
            } while ($saved->file === $initial->file && microtime(true) < $deadline);
            $cdc->stop();
            $result = $done->pop(2);
            $sql->query("INSERT INTO {$a} VALUES (1, NULL)");
            if ($result instanceof \Throwable) {
                throw $result;
            }
            self::assertTrue($result, '停止应在空闲心跳到达时生效');
            self::assertNotSame($initial->file, $saved->file);
            $head = $sql->query("SHOW BINLOG EVENTS IN '{$saved->file}' LIMIT 2");
            self::assertSame('Previous_gtids', $head[1]['Event_type']);
            self::assertSame((int) $head[1]['End_log_pos'], $saved->position);
            self::assertNull($saved->eventTimestamp);
            self::assertSame($initial->tables, $saved->tables);
            self::assertSame(1, self::nextTransaction($cdc)->getEvents()[0]->getAfter()['id']);
        });
    }

    public function testFailedFirstCallbackAfterRotationResumesAtNewFile(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a): void {
            $initial = $cdc->initialize();
            $sql->query('FLUSH BINARY LOGS');
            $sql->query("INSERT INTO {$a} VALUES (1, 2)");
            $failure = new RuntimeException('轮转后回调失败');
            try {
                $cdc->setOnTransaction(static function (Transaction $tx) use (&$failed, $failure): void {
                    $failed = $tx;
                    throw $failure;
                })->subscribe();
                self::fail('回调异常必须传播');
            } catch (RuntimeException $error) {
                self::assertSame($failure, $error);
            }
            $saved = $cdc->getCheckpoint();
            self::assertNotSame($initial->file, $saved->file);
            self::assertSame($failed->getBinlogFile(), $saved->file);
            $head = $sql->query("SHOW BINLOG EVENTS IN '{$saved->file}' LIMIT 2");
            self::assertSame('Previous_gtids', $head[1]['Event_type']);
            self::assertSame((int) $head[1]['End_log_pos'], $saved->position);
            self::assertEquals($failed, self::nextTransaction($cdc));
        });
    }

    public function testCallbackFailureAndSqliteAbortReplaySameDdl(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $b): void {
            $initial = $cdc->initialize();
            $sql->query("INSERT INTO {$a} VALUES (1,2)");
            $ddl = "ALTER TABLE {$a} CHANGE n amount INT FIRST";
            $sql->query($ddl);
            $sql->query("UPDATE {$a} SET amount=5 WHERE id=1");
            $sql->query("RENAME TABLE {$a} TO {$b}");
            $sql->query("DROP TABLE {$b}");
            $seen = [];
            $failure = new RuntimeException('下游失败');
            try {
                $cdc->setOnTransaction(function (Transaction $tx) use ($cdc, &$seen, $initial, $failure): void {
                    $seen[] = $tx;
                    if (count($seen) === 1) {
                        self::assertEquals($initial, $cdc->getCheckpoint());
                        try {
                            $cdc->clear();
                            self::fail('回调期间不能清空');
                        } catch (SubscriptionLockedException) {
                            return;
                        }
                    }
                    self::assertSame($seen[0]->getEndPosition(), $cdc->getCheckpoint()->position);
                    throw $failure;
                })->subscribe();
                self::fail('回调异常必须传播');
            } catch (RuntimeException $error) {
                self::assertSame($failure, $error);
            }
            $before = $cdc->getCheckpoint();
            self::assertSame($initial->tables, $before->tables);
            self::assertTrue($seen[1]->isDdl());
            $event = $seen[1]->getEvents()[0];
            self::assertSame($ddl, $event->getSql());
            self::assertSame(['id', 'n'], $event->getSchemaChanges()[0]->beforeSchema->getColumnNames());
            self::assertSame(['amount', 'id'], $event->getSchemaChanges()[0]->afterSchema->getColumnNames());
            $db = new PDO('sqlite:' . $this->config->getSqlitePath());
            $db->exec("CREATE TRIGGER fail_ack AFTER UPDATE ON cdc_checkpoint
                BEGIN SELECT RAISE(ABORT, '拒绝更新位点'); END");
            try {
                self::nextTransaction($cdc);
                self::fail('SQLite 异常必须传播');
            } catch (CheckpointException $error) {
                self::assertStringContainsString('拒绝更新位点', $error->getMessage());
            }
            self::assertEquals($before, $cdc->getCheckpoint());
            $db->exec('DROP TRIGGER fail_ack');
            self::assertEquals($seen[1], self::nextTransaction($cdc));
            $schema = SchemaRepository::fromCheckpoint($cdc->getCheckpoint());
            self::assertSame(['amount', 'id'], $schema->getTable('cdc_test', $a)->getColumnNames());
            $update = self::nextTransaction($cdc)->getEvents()[0];
            self::assertSame(['amount' => 5, 'id' => 1], $update->getAfter());
            $rename = self::nextTransaction($cdc)->getEvents()[0]->getSchemaChanges()[0];
            self::assertSame([$a, $b], [$rename->beforeTable, $rename->afterTable]);
            self::assertArrayNotHasKey($a, $cdc->getCheckpoint()->tables);
            self::assertArrayHasKey($b, $cdc->getCheckpoint()->tables);
            $drop = self::nextTransaction($cdc)->getEvents()[0]->getSchemaChanges()[0];
            self::assertNull($drop->afterSchema);
            self::assertArrayNotHasKey($b, $cdc->getCheckpoint()->tables);
        });
    }

    /** Maxwell test_create_like、test_create_select，保留源字段名和浮点类型。 */
    public function testMaxwellFloatFromLikeAndSelect(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $b): void {
            $sql->query("ALTER TABLE {$a} CHANGE n flt FLOAT");
            $sql->query("INSERT INTO {$a} VALUES (1,0.5)");
            $cdc->initialize();
            $sql->query("CREATE TABLE {$b} LIKE {$a}");
            $sql->query("INSERT INTO {$b} VALUES (1,1.5)");
            $sql->query("DROP TABLE {$b}");
            $sql->query("CREATE TABLE {$b} SELECT * FROM {$a}");
            self::assertTrue(self::nextTransaction($cdc)->isDdl());
            self::assertSame(['id' => 1, 'flt' => 1.5], self::nextTransaction($cdc)->getEvents()[0]->getAfter());
            self::assertTrue(self::nextTransaction($cdc)->isDdl());
            $tx = self::nextTransaction($cdc);
            self::assertTrue($tx->isDdl());
            self::assertSame(['id' => 1, 'flt' => 0.5], $tx->getEvents()[1]->getAfter());
        });
    }

    public function testCreateSelectIncludesRowsBeforeAck(): void
    {
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a, string $b): void {
            $sql->query("INSERT INTO {$a} VALUES (1,2),(3,4)");
            $cdc->initialize();
            $sql->query("CREATE TABLE {$b} AS SELECT * FROM {$a} ORDER BY id");
            $tx = self::nextTransaction($cdc);
            self::assertTrue($tx->isDdl());
            self::assertNotNull($tx->getXid());
            $events = $tx->getEvents();
            self::assertCount(3, $events);
            self::assertSame(EventType::DDL, $events[0]->getType());
            self::assertNull($events[0]->getSchemaChanges()[0]->beforeSchema);
            self::assertSame(['id' => 3, 'n' => 4], $events[2]->getAfter());
            self::assertArrayHasKey($b, $cdc->getCheckpoint()->tables);
        });
    }

    public function testKilledDdlCallbackOnlyReplaysUnconfirmedTransaction(): void
    {
        $worker = <<<'PHP'
require 'vendor/autoload.php';
Swoole\Coroutine\run(function () use ($argv) {
    $config = new EasySwoole\MysqlCdc\Config(json_decode($argv[1], true));
    $config->setPassword((string) getenv('CDC_TEST_PASSWORD'));
    $cdc = new EasySwoole\MysqlCdc\MysqlCdc($config);
    $cdc->setOnTransaction(function ($tx) {
        if ($tx->isDdl()) {
            echo $tx->getStartPosition(), "\n";
            Swoole\Coroutine::sleep(20);
        }
    })->subscribe(EasySwoole\MysqlCdc\StartupMode::RESUME);
});
PHP;
        $this->runWithTables(function (Connection $sql, MysqlCdc $cdc, string $a) use ($worker): void {
            $initial = $cdc->initialize();
            $sql->query("INSERT INTO {$a} VALUES (1,2)");
            $sql->query("ALTER TABLE {$a} ADD COLUMN added INT");
            $params = [
                'host' => '127.0.0.1', 'port' => $this->config->getPort(), 'database' => 'cdc_test',
                'user' => 'root', 'serverId' => 19011, 'sqlitePath' => $this->config->getSqlitePath(),
            ];
            if (getenv('CDC_TEST_CA_FILE')) {
                $params['tlsMode'] = 'verify_ca';
                $params['tlsCaFile'] = getenv('CDC_TEST_CA_FILE');
            }
            $child = proc_open([PHP_BINARY, '-r', $worker, json_encode($params, JSON_THROW_ON_ERROR)],
                [1 => ['pipe', 'w']], $pipes, dirname(__DIR__, 2));
            self::assertIsResource($child);
            try {
                stream_set_timeout($pipes[1], 10);
                $start = (int) fgets($pipes[1]);
                self::assertGreaterThan($initial->position, $start);
            } finally {
                proc_terminate($child, 9);
                fclose($pipes[1]);
                proc_close($child);
            }
            $saved = $cdc->getCheckpoint();
            self::assertSame($start, $saved->position);
            self::assertSame($initial->tables, $saved->tables);
            $tx = self::nextTransaction($cdc);
            self::assertSame($start, $tx->getStartPosition());
            self::assertTrue($tx->isDdl());
            self::assertSame(['id', 'n', 'added'], array_column($cdc->getCheckpoint()->tables[$a], 'COLUMN_NAME'));
        });
    }

    public function testResumeAcrossDropAndRecreateDatabase(): void
    {
        $this->runInCoroutine(function (): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $db = 'resub_' . bin2hex(random_bytes(6));
            try {
                $sql->query("CREATE DATABASE {$db}");
                $sql->query("CREATE TABLE {$db}.t (id INT PRIMARY KEY)");
                $this->config->setDatabase($db);
                $cdc = new MysqlCdc($this->config);
                $cdc->initialize();
                $sql->query("DROP DATABASE {$db}");
                self::assertTrue(self::nextTransaction($cdc)->isDdl());
                self::assertSame([], $cdc->getCheckpoint()->tables);
                self::assertTrue($cdc->getCheckpoint()->schemaMetadata['dropped']);
                $sql->query("CREATE DATABASE {$db} DEFAULT CHARSET latin1");
                $sql->query("CREATE TABLE {$db}.t (new_id INT PRIMARY KEY)");
                $sql->query("INSERT INTO {$db}.t VALUES (7)");
                self::nextTransaction($cdc);
                self::assertSame('latin1_swedish_ci', $cdc->getCheckpoint()->schemaMetadata['collation']);
                self::nextTransaction($cdc);
                self::assertSame(['new_id' => 7], self::nextTransaction($cdc)->getEvents()[0]->getAfter());
            } finally {
                $sql->query("DROP DATABASE IF EXISTS {$db}");
                $sql->close();
            }
        });
    }
}
