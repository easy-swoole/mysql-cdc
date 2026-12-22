<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use PDO;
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
        $cdc->subscribe(function (Transaction $tx) use ($cdc, &$transaction): void {
            $transaction = $tx;
            $cdc->stop();
        }, StartupMode::RESUME);
        $saved = $cdc->getCheckpoint();
        self::assertSame($transaction->getBinlogFile(), $saved->file);
        self::assertSame($transaction->getEndPosition(), $saved->position);
        self::assertSame($transaction->getTimestamp(), $saved->eventTimestamp);
        return $transaction;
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
            $events = $transaction->getEvents();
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
                    $cdc->subscribe(static function () use ($cdc): void {
                        $cdc->stop();
                        self::fail('空闲停止后不能再交付下一笔事务');
                    });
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
            self::assertSame(4, $saved->position);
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
                $cdc->subscribe(static function (Transaction $tx) use (&$failed, $failure): void {
                    $failed = $tx;
                    throw $failure;
                });
                self::fail('回调异常必须传播');
            } catch (RuntimeException $error) {
                self::assertSame($failure, $error);
            }
            $saved = $cdc->getCheckpoint();
            self::assertNotSame($initial->file, $saved->file);
            self::assertSame($failed->getBinlogFile(), $saved->file);
            self::assertSame(4, $saved->position);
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
                $cdc->subscribe(function (Transaction $tx) use ($cdc, &$seen, $initial, $failure): void {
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
                });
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
    $cdc->subscribe(function ($tx) {
        if ($tx->isDdl()) {
            echo $tx->getStartPosition(), "\n";
            Swoole\Coroutine::sleep(20);
        }
    }, EasySwoole\MysqlCdc\StartupMode::RESUME);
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
