<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Protocol\Connection;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;

final class XaTest extends MySqlTestCase
{
    private Connection $sql;
    private MysqlCdc $cdc;
    private string $table;
    private string $a;
    private string $b;
    private ?string $prefix = null;
    private array $pending = [];

    protected function setUp(): void
    {
        parent::setUp();
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(19012);
        $this->config->setTimeout(3.0);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-xa-'));
    }

    protected function tearDown(): void
    {
        $this->removeCheckpoint();
    }

    private function runXa(callable $test): void
    {
        $this->runInCoroutine(function () use ($test): void {
            $sql = $this->sql = new Connection($this->config);
            $sql->connect();
            $name = bin2hex(random_bytes(6));
            $this->table = "xa_{$name}";
            $this->a = "X'00{$name}',X'ff01',456";
            $this->b = "X'00{$name}',X'ff02',456";
            $this->cdc = new MysqlCdc($this->config);
            try {
                $sql->query("CREATE TABLE {$this->table} (id INT PRIMARY KEY, v VARBINARY(30)) ENGINE=InnoDB");
                $sql->query("SET SESSION binlog_rows_query_log_events=ON");
                $source = $sql->query('SELECT @@server_uuid AS uuid, @@gtid_mode AS mode, VERSION() AS version')[0];
                if ($source['mode'] === 'ON' && version_compare($source['version'], '8.4', '>=')) {
                    $sql->query("SET SESSION gtid_next='AUTOMATIC:Branch_{$name}'");
                    $this->prefix = "{$source['uuid']}:branch_{$name}:";
                }
                $test();
            } finally {
                foreach (array_keys($this->pending) as $id) {
                    $sql->query("XA ROLLBACK {$id}");
                }
                $sql->query("DROP TABLE IF EXISTS {$this->table}");
                $sql->close();
            }
        });
    }

    private function prepare(string $id, int $value, bool $onePhase = false): void
    {
        $this->sql->query("XA START {$id}");
        $this->sql->query("INSERT INTO {$this->table} VALUES ({$value}, X'00ff01')");
        $this->sql->query("XA END {$id}");
        if ($onePhase) {
            $this->sql->query("XA COMMIT {$id} ONE PHASE");
        } else {
            $this->sql->query("XA PREPARE {$id}");
            $this->pending[$id] = true;
        }
    }

    private function resolve(string $id, bool $commit): void
    {
        $action = $commit ? 'COMMIT' : 'ROLLBACK';
        $this->sql->query("XA {$action} {$id}");
        unset($this->pending[$id]);
    }

    private function local(): PDO
    {
        return new PDO('sqlite:' . $this->config->getSqlitePath());
    }

    private function savedIds(): array
    {
        return $this->local()->query('SELECT xid FROM cdc_xa_transaction ORDER BY xid')->fetchAll(PDO::FETCH_COLUMN);
    }

    private function nextTransaction(): Transaction
    {
        $this->cdc->setOnTransaction(function (Transaction $tx) use (&$received): void {
            $received = $tx;
            $this->cdc->stop();
        })->subscribe(StartupMode::RESUME);
        self::assertSame($received->getEndPosition(), $this->cdc->getCheckpoint()->position);
        return $received;
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testPartialXaImagesAreCheckedAtPrepareAndAfterRestart(bool $commit): void
    {
        $this->runXa(function () use ($commit): void {
            $this->sql->query("INSERT INTO {$this->table} VALUES (1, 'old')");
            $initial = $this->cdc->initialize();
            $this->sql->query('SET SESSION binlog_row_image=MINIMAL');
            $this->sql->query("XA START {$this->a}");
            $this->sql->query("UPDATE {$this->table} SET v=NULL WHERE id=1");
            $this->sql->query("XA END {$this->a}");
            $this->sql->query("XA PREPARE {$this->a}");
            $this->pending[$this->a] = true;
            $this->sql->query("INSERT INTO {$this->table} VALUES (2,'next')");
            $this->resolve($this->a, $commit);

            $this->assertPartialXaRejected(0);
            self::assertEquals($initial, $this->cdc->getCheckpoint());
            $this->config->setAllowPartialRowImages(true);
            self::assertSame(2, $this->nextTransaction()->getEvents()[0]->getAfter()['id']);

            // 准备段已落盘。恢复时切回严格模式，不能交付缺列的 XA 结束段。
            $this->assertPartialXaRejected(1);
            $this->config->setAllowPartialRowImages(true);
            $tx = $this->nextTransaction();
            self::assertTrue($tx->isXa());
            self::assertSame($commit, $tx->isCommitted());
            self::assertSame(['id' => 1], $tx->getEvents()[0]->getBefore());
            self::assertSame(['v' => null], $tx->getEvents()[0]->getAfter());
            self::assertSame([], $this->savedIds());
        });
    }

    private function assertPartialXaRejected(int $pending): void
    {
        $this->config->setAllowPartialRowImages(false);
        $this->cdc = new MysqlCdc($this->config);
        $saved = $this->cdc->getCheckpoint();
        try {
            $this->cdc->setOnTransaction(static fn() => self::fail('严格模式不得交付部分行镜像'))->subscribe(StartupMode::RESUME);
            self::fail('严格模式必须停止');
        } catch (BinlogException $error) {
            self::assertStringContainsString('行镜像不完整', $error->getMessage());
        }
        self::assertEquals($saved, $this->cdc->getCheckpoint());
        self::assertCount($pending, $this->savedIds());
    }

    public function testRefreshPreservesPendingXaAcrossForeignKeyIndexChange(): void
    {
        $this->runXa(function (): void {
            $table = $this->table . '_child';
            $this->config->setGtidMode($this->sql->query('SELECT @@gtid_mode AS mode')[0]['mode'] === 'ON');
            $this->cdc->initialize();
            $this->sql->query("CREATE TABLE {$table} (id INT PRIMARY KEY, a INT, b INT,
                CONSTRAINT {$table} FOREIGN KEY(a) REFERENCES {$table}(id))");
            try {
                $this->nextTransaction();
                $this->prepare($this->a, 1);
                $this->sql->query("INSERT INTO {$this->table} VALUES (2, NULL)");
                $this->nextTransaction();
                $before = $this->cdc->getCheckpoint();
                $pending = $this->cdc->getPendingXaTransactions();
                self::assertCount(1, $pending);
                $fresh = $this->cdc->syncSchema();
                self::assertSame($before->position, $fresh->position);
                self::assertSame($before->gtidSet, $fresh->gtidSet);
                self::assertSame($pending, $this->cdc->getPendingXaTransactions());
                $this->sql->query("ALTER TABLE {$table} ADD KEY ab(a,b)");
                $this->sql->query("ALTER TABLE {$table} ADD KEY {$table}(b)");
                $this->cdc = new MysqlCdc($this->config);
                $this->nextTransaction();
                $this->nextTransaction();
                $schema = SchemaRepository::fromCheckpoint($this->cdc->getCheckpoint());
                self::assertSame(['id'], $schema->getTable('cdc_test', $table)->getPrimaryKey());
                $this->resolve($this->a, true);
                self::assertSame(1, $this->nextTransaction()->getEvents()[0]->getAfter()['id']);
                self::assertSame([], $this->cdc->getPendingXaTransactions());
            } finally {
                $this->sql->query("DROP TABLE {$table}");
            }
        });
    }

    public function testReadOnlyRefreshPreservesPreparedXa(): void
    {
        $user = getenv('CDC_SUBSCRIBER_USER');
        if (!$user) {
            self::markTestSkipped('需要 CDC_SUBSCRIBER_USER 指向仅授予复制与读表权限的账号');
        }
        $this->runXa(function () use ($user): void {
            $this->sql->query("ALTER TABLE {$this->table} ADD KEY k(v)");
            $this->config->setUser($user);
            $this->config->setPassword((string) getenv('CDC_SUBSCRIBER_PASSWORD'));
            $this->cdc->initialize();
            $this->prepare($this->a, 1);
            $this->sql->query("INSERT INTO {$this->table} VALUES (2, NULL)");
            $this->nextTransaction();
            $before = $this->cdc->getCheckpoint();
            $pending = $this->cdc->getPendingXaTransactions();
            self::assertCount(1, $pending);
            self::assertEquals($before, $this->cdc->initialize());
            $fresh = $this->cdc->syncSchema();
            self::assertSame($before->position, $fresh->position);
            self::assertEquals($pending, $this->cdc->getPendingXaTransactions());
            $this->resolve($this->a, true);
            $this->nextTransaction();
            self::assertSame([], $this->cdc->getPendingXaTransactions());
        });
    }

    /** 子进程确认普通事务后保持读取，父进程观察 SQLite 的真实提交再发送 SIGKILL。 */
    public function testKillAfterLaterTransactionThenCommitAcrossRotation(): void
    {
        $this->runXa(function (): void {
            $initial = $this->cdc->initialize();
            $this->prepare($this->a, 1);
            $this->sql->query("INSERT INTO {$this->table} VALUES (2,NULL)");
            $this->killSubscriber(function ($output) use (&$end): void {
                [$id, $end, $gtid] = json_decode((string) fgets($output), true, 512, JSON_THROW_ON_ERROR);
                self::assertSame(2, $id);
                if ($this->prefix !== null) {
                    self::assertSame($this->prefix . '2', $gtid);
                }
                $deadline = microtime(true) + 5;
                while ($this->cdc->getCheckpoint()->position !== $end && microtime(true) < $deadline) {
                    \Swoole\Coroutine::sleep(0.01);
                }
                self::assertSame($end, $this->cdc->getCheckpoint()->position);
            });
            self::assertSame([$this->a], $this->savedIds());
            self::assertSame($end, $this->cdc->getCheckpoint()->position);
            $this->sql->query('FLUSH BINARY LOGS');
            $this->resolve($this->a, true);
            $tx = $this->nextTransaction();
            self::assertTrue($tx->isXa());
            self::assertSame($this->a, $tx->getXaId());
            self::assertNotSame($initial->file, $tx->getBinlogFile());
            if ($this->prefix !== null) {
                self::assertSame($this->prefix . '1', $tx->getPrepareGtid());
                self::assertSame($this->prefix . '3', $tx->getGtid());
            }
            $row = $tx->getEvents()[0];
            self::assertSame(['id' => 1, 'v' => "\0\xff\x01"], $row->getAfter());
            self::assertSame(['id'], $row->getPrimaryKey());
            self::assertStringContainsString("INSERT INTO {$this->table}", $row->getSql());
            self::assertSame([], $this->savedIds());
        });
    }

    /** S346、S349。XA 和普通事务的文件在后续换键、重开后仍能按原键反向定位。 */
    public function testMixedAlterDoesNotChangeEarlierSpilledKeys(): void
    {
        $this->runXa(function (): void {
            $this->config->setTransactionBufferBytes(1);
            $this->sql->query("ALTER TABLE {$this->table} DROP v, ADD a INT NOT NULL, ADD b INT NOT NULL");
            $this->cdc->initialize();
            $this->sql->query("XA START {$this->a}");
            $this->sql->query("INSERT INTO {$this->table} VALUES(1,7,8)");
            $this->sql->query("XA END {$this->a}");
            $this->sql->query("XA PREPARE {$this->a}");
            $this->pending[$this->a] = true;
            $this->sql->query("INSERT INTO {$this->table} VALUES(2,8,9)");
            $ordinary = $this->nextTransaction();
            $this->cdc = new MysqlCdc($this->config);
            $this->resolve($this->a, true);
            $xa = $this->nextTransaction();
            self::assertTrue($xa->isXa());
            $ddl = "ALTER TABLE {$this->table} ADD KEY ix(a), MODIFY b INT NOT NULL FIRST, "
                . "DROP PRIMARY KEY, ADD PRIMARY KEY(a,b), ADD UNIQUE KEY uk(id)";
            $this->sql->query($ddl);
            $change = $this->nextTransaction();
            self::assertCount(1, $change->getEvents());
            self::assertSame($ddl, $change->getEvents()[0]->getSql());
            $this->cdc = new MysqlCdc($this->config);
            $this->sql->query("DELETE FROM {$this->table} WHERE id=1");
            $delete = $this->nextTransaction()->getEvents()[0];
            self::assertSame(['b' => 8, 'id' => 1, 'a' => 7], $delete->getBefore());
            self::assertSame([7,8], $delete->toSql()->parameters);
            self::assertSame([1], $delete->toSql(['id'])->parameters);
            foreach ([1 => $xa, 2 => $ordinary] as $id => $transaction) {
                self::assertTrue($transaction->getEvents()->isFileBacked());
                $inverse = $transaction->toBackEvents()[0];
                self::assertSame(['id'], $inverse->getPrimaryKey());
                self::assertSame([$id], $inverse->toSql()->parameters);
            }
        });
    }

    public function testPreparedDescendingPrimaryKeySurvivesRestart(): void
    {
        $this->runXa(function (): void {
            $this->config->setTransactionBufferBytes(1);
            $this->sql->query("ALTER TABLE {$this->table} DROP PRIMARY KEY, MODIFY v VARBINARY(30) NOT NULL, ADD PRIMARY KEY(v(5) DESC,id)");
            $this->cdc = new MysqlCdc($this->config);
            $this->cdc->initialize();
            $this->prepare($this->a, 1);
            $this->sql->query("INSERT INTO {$this->table} VALUES (2,0x02)");
            self::assertFalse($this->nextTransaction()->isXa());
            $this->cdc = new MysqlCdc($this->config);
            $this->resolve($this->a, true);
            $tx = $this->nextTransaction();
            self::assertTrue($tx->isXa());
            self::assertTrue($tx->getEvents()->isFileBacked());
            $table = $tx->getEvents()[0]->getSchema();
            self::assertSame(['v', 'id'], $table->getPrimaryKey());
            self::assertSame(5, $table->primaryKey[0]->prefixLength);
            self::assertTrue($table->primaryKey[0]->descending);
            self::assertFalse($table->primaryKey[1]->descending);
        });
    }

    /** S405。准备时一行一块，重建订阅后只保留一份历史 ENUM 定义。 */
    public function testPreparedEnumBlocksShareSchemaAfterRestart(): void
    {
        $this->runXa(function (): void {
            $ids = range(1, 512);
            $members = implode(',', array_map(static fn(int $n) => "'category_{$n}'", $ids));
            $values = implode(',', array_map(static fn(int $n) => "({$n},'category_{$n}')", $ids));
            $this->sql->query("ALTER TABLE {$this->table} MODIFY v ENUM({$members})");
            $this->config->setTransactionBufferBytes(1);
            $this->cdc->initialize();
            $this->sql->query("XA START {$this->a}");
            $insert = "INSERT INTO {$this->table} VALUES {$values}";
            $this->sql->query($insert);
            $this->sql->query("XA END {$this->a}");
            $this->sql->query("XA PREPARE {$this->a}");
            $this->pending[$this->a] = true;
            $this->sql->query("INSERT INTO {$this->table} VALUES (513, NULL)");
            self::assertFalse($this->nextTransaction()->isXa());
            self::assertSame(512, $this->local()->query('SELECT COUNT(*) FROM cdc_xa_chunk')->fetchColumn());

            $this->config->setTransactionBufferBytes(8 * 1024 * 1024);
            $this->cdc = new MysqlCdc($this->config);
            $this->resolve($this->a, true);
            $events = $this->nextTransaction()->getEvents();
            self::assertCount(512, $events);
            self::assertFalse($events->isFileBacked());
            $schema = $events[0]->getSchema();
            foreach ($events as $index => $event) {
                $id = $index + 1;
                self::assertSame($schema, $event->getSchema());
                self::assertSame(['id' => $id, 'v' => "category_{$id}"], $event->getAfter());
                self::assertSame($insert, $event->getSql());
            }
            self::assertSame([], $this->savedIds());
        });
    }

    public function testPreparedMultiStatementRowsKeepSqlTypesAndOrder(): void
    {
        $this->runXa(function (): void {
            $this->config->setTransactionBufferBytes(1);
            $this->cdc->initialize();
            $this->sql->query("XA START {$this->a}");
            $insert = "INSERT INTO {$this->table} VALUES (1,X'ff00'),(2,NULL)";
            $update = "UPDATE {$this->table} SET v=X'00ff' WHERE id=1";
            $delete = "DELETE FROM {$this->table} WHERE id=2";
            foreach ([$insert, $update, $delete] as $statement) {
                $this->sql->query($statement);
            }
            $this->sql->query("XA END {$this->a}");
            $this->sql->query("XA PREPARE {$this->a}");
            $this->pending[$this->a] = true;
            $this->sql->query("INSERT INTO {$this->table} VALUES (3,NULL)");
            self::assertFalse($this->nextTransaction()->isXa());
            $this->resolve($this->a, true);
            $events = iterator_to_array($this->nextTransaction()->getEvents());
            self::assertSame([$insert, $insert, $update, $delete], array_map(fn($e) => $e->getSql(), $events));
            self::assertSame([EventType::INSERT, EventType::INSERT, EventType::UPDATE, EventType::DELETE],
                array_map(fn($e) => $e->getType(), $events));
            self::assertSame(['id' => 1, 'v' => "\xff\0"], $events[2]->getBefore());
            self::assertSame(['id' => 1, 'v' => "\0\xff"], $events[2]->getAfter());
            self::assertSame(['id' => 2, 'v' => null], $events[3]->getBefore());
            self::assertSame([], $this->savedIds());
        });
    }

    public function testInterleavedRollbackAndOnePhase(): void
    {
        $this->runXa(function (): void {
            $this->cdc->initialize();
            $this->prepare($this->a, 1);
            $this->prepare($this->b, 2);
            $this->prepare("X'61',X'',0", 3, true);
            $this->resolve($this->b, false);
            $this->resolve($this->a, true);
            $one = $this->nextTransaction();
            self::assertSame("X'61',X'',0", $one->getXaId());
            self::assertNull($one->getPrepareGtid());
            self::assertSame(3, $one->getEvents()[0]->getAfter()['id']);
            self::assertTrue($one->isCommitted());
            self::assertSame([$this->a, $this->b], $this->savedIds());
            $rollback = $this->nextTransaction();
            self::assertTrue($rollback->isRolledBack());
            self::assertSame($this->b, $rollback->getXaId());
            self::assertSame(2, $rollback->getEvents()[0]->getAfter()['id']);
            self::assertSame([$this->a], $this->savedIds());
            $tx = $this->nextTransaction();
            self::assertTrue($tx->isCommitted());
            self::assertSame($this->a, $tx->getXaId());
            self::assertSame(1, $tx->getEvents()[0]->getAfter()['id']);
            self::assertSame([], $this->savedIds());
            self::assertSame([1, 3], array_map('intval', array_column(
                $this->sql->query("SELECT id FROM {$this->table} ORDER BY id"), 'id')));
        });
    }

    /** 回调失败、保存 PREPARE 失败和确认结束段失败均应能重试，不能提前丢弃分支。 */
    #[TestWith([true])]
    #[TestWith([false])]
    public function testPrepareAndCommitAreAtomicWithCheckpoint(bool $commit): void
    {
        $this->runXa(function () use ($commit): void {
            $initial = $this->cdc->initialize();
            $this->prepare($this->a, 1);
            $this->resolve($this->a, $commit);
            $db = $this->local();
            $trigger = "CREATE TRIGGER fail_ack AFTER UPDATE ON cdc_checkpoint
                BEGIN SELECT RAISE(ABORT, '模拟位点提交失败'); END";
            $db->exec($trigger);
            try {
                $this->cdc->setOnTransaction(static function (): void {
                    self::fail('准备段不能回调');
                })->subscribe();
                self::fail('PREPARE 的写入应当失败');
            } catch (CheckpointException $error) {
                self::assertStringContainsString('模拟位点提交失败', $error->getMessage());
            }
            self::assertSame([], $this->savedIds());
            self::assertEquals($initial, $this->cdc->getCheckpoint());
            $db->exec('DROP TRIGGER fail_ack');

            $failure = new RuntimeException('下游失败');
            try {
                $this->cdc->setOnTransaction(function (Transaction $tx) use ($db, $failure, &$failed): void {
                    $failed = $tx;
                    // 回调期间另一连接可以获得写锁，CDC 不应跨回调持有 SQLite 事务。
                    $db->exec('BEGIN IMMEDIATE');
                    $db->exec('ROLLBACK');
                    throw $failure;
                })->subscribe();
                self::fail('回调应当失败');
            } catch (RuntimeException $error) {
                self::assertSame($failure, $error);
            }
            self::assertSame($commit, $failed->isCommitted());
            $prepared = $this->cdc->getCheckpoint();
            self::assertSame($failed->getStartPosition(), $prepared->position);
            self::assertSame([$this->a], $this->savedIds());

            $db->exec($trigger);
            try {
                $this->nextTransaction();
                self::fail('结束段的位点提交应当失败');
            } catch (CheckpointException $error) {
                self::assertStringContainsString('模拟位点提交失败', $error->getMessage());
            }
            self::assertEquals($prepared, $this->cdc->getCheckpoint());
            self::assertSame([$this->a], $this->savedIds());
            $db->exec('DROP TRIGGER fail_ack');
            self::assertEquals($failed, $this->nextTransaction());
            self::assertSame([], $this->savedIds());
        });
    }

    public function testSourceLockWaitInCallbackLeavesPreviousPrepareRecoverable(): void
    {
        $this->runXa(function (): void {
            $this->cdc->initialize();
            $this->prepare($this->a, 1);
            $this->sql->query("INSERT INTO {$this->table} VALUES (2, NULL)");
            $blocked = new Connection($this->config);
            $blocked->connect();
            try {
                $blocked->query('SET SESSION innodb_lock_wait_timeout=1');
                $this->cdc->setOnTransaction(function (Transaction $tx) use ($blocked, &$start): void {
                    self::assertSame(2, $tx->getEvents()[0]->getAfter()['id']);
                    $start = $tx->getStartPosition();
                    // 模拟下游反查源库中被待决 XA 持锁的行。锁超时必须向上传递。
                    $blocked->query("SELECT * FROM {$this->table} WHERE id=1 FOR UPDATE");
                    self::fail('源库应该仍持有 XA 行锁');
                })->subscribe();
            } catch (MySqlException $error) {
                self::assertSame(1205, $error->getCode());
            } finally {
                $blocked->close();
            }
            self::assertSame($start, $this->cdc->getCheckpoint()->position);
            self::assertSame([$this->a], $this->savedIds());
            $this->resolve($this->a, true);
            self::assertSame(2, $this->nextTransaction()->getEvents()[0]->getAfter()['id']);
            self::assertSame(1, $this->nextTransaction()->getEvents()[0]->getAfter()['id']);
            self::assertSame([], $this->savedIds());
        });
    }

    /** 两条独立连接反向申请行锁，确保回调抛出真实的 InnoDB 死锁异常。 */
    public function testCallbackDeadlockVictimCanRetryWhileXaIsPending(): void
    {
        $this->runXa(function (): void {
            $this->sql->query("INSERT INTO {$this->table} VALUES (10,NULL),(11,NULL)");
            $this->cdc->initialize();
            $this->prepare($this->a, 1);
            $this->sql->query("INSERT INTO {$this->table} VALUES (2, NULL)");
            try {
                $this->cdc->setOnTransaction(function (Transaction $tx) use (&$start): void {
                    $start = $tx->getStartPosition();
                    $connections = [];
                    foreach ([10, 11] as $id) {
                        $connection = new Connection($this->config);
                        $connection->connect();
                        $connection->query('SET SESSION innodb_lock_wait_timeout=3');
                        $connection->query('BEGIN');
                        $connection->query("SELECT id FROM {$this->table} WHERE id={$id} FOR UPDATE");
                        $connections[$id] = $connection;
                    }
                    $done = new Channel(2);
                    foreach ($connections as $id => $connection) {
                        Coroutine::create(function () use ($connection, $id, $done): void {
                            $other = 21 - $id;
                            $result = true;
                            try {
                                $connection->query("SELECT id FROM {$this->table} WHERE id={$other} FOR UPDATE", 5);
                            } catch (\Throwable $error) {
                                $result = $error;
                            } finally {
                                $connection->close();
                                $done->push($result);
                            }
                        });
                    }
                    $results = [$done->pop(6), $done->pop(6)];
                    self::assertContains(true, $results);
                    foreach ($results as $result) {
                        if ($result instanceof MySqlException) {
                            throw $result;
                        }
                    }
                    self::fail('预期收到死锁异常');
                })->subscribe();
            } catch (MySqlException $error) {
                self::assertSame(1213, $error->getCode());
            }
            self::assertSame($start, $this->cdc->getCheckpoint()->position);
            self::assertSame([$this->a], $this->savedIds());
            $this->resolve($this->a, true);
            self::assertSame(2, $this->nextTransaction()->getEvents()[0]->getAfter()['id']);
            self::assertSame(1, $this->nextTransaction()->getEvents()[0]->getAfter()['id']);
            self::assertSame([], $this->savedIds());
        });
    }

    public function testResetDiscardsLocalPrepareAndStartsAtNewPosition(): void
    {
        $this->runXa(function (): void {
            $this->cdc->initialize();
            $this->prepare($this->a, 1);
            $this->sql->query("INSERT INTO {$this->table} VALUES (2,NULL)");
            self::assertSame(2, $this->nextTransaction()->getEvents()[0]->getAfter()['id']);
            $this->resolve($this->a, true);
            self::assertSame([$this->a], $this->savedIds());

            // 源端已提交，本地还没读到结束段。显式重置放弃这段积压。
            $this->sql->query("INSERT INTO {$this->table} VALUES (3,NULL)");
            $start = $this->cdc->reset();
            self::assertEquals($start, $this->cdc->getCheckpoint());
            self::assertSame([], $this->cdc->getPendingXaTransactions());
            $this->sql->query("INSERT INTO {$this->table} VALUES (4,NULL)");
            self::assertSame(4, $this->nextTransaction()->getEvents()[0]->getAfter()['id']);
        });
    }

    public function testSeekPreservesOnlyPendingBranchesAndHandlesMissingXa(): void
    {
        $this->runXa(function (): void {
            if ($this->sql->query('SELECT @@gtid_mode AS mode')[0]['mode'] !== 'ON') {
                self::markTestSkipped('需要 GTID');
            }
            $this->config->setGtidMode(true);
            $this->prepare($this->a, 1);
            $this->cdc->initialize();
            $this->resolve($this->a, true);
            $this->prepare($this->b, 2);
            $this->sql->query("INSERT INTO {$this->table} VALUES (3,NULL)");
            $this->resolve($this->b, false);
            $this->prepare($this->b, 4);
            $this->resolve($this->b, true);
            $gtids = [];
            foreach ($this->cdc->events(StartupMode::RESUME) as $event) {
                if ($event->data instanceof \EasySwoole\MysqlCdc\Binlog\Data\Gtid) {
                    $gtids[] = $event->data->identifier();
                    if (count($gtids) === 6) {
                        break;
                    }
                }
            }
            $old = $this->cdc->getCheckpoint();
            $subscriptionCalls = 0;
            $this->cdc->setOnMissingXa(static function () use (&$subscriptionCalls): bool {
                ++$subscriptionCalls;
                return true;
            });
            try {
                $this->cdc->seekToGtid($gtids[2]);
                self::fail('缺失不应自动跳过');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::XA_NOT_FOUND, $error->reason);
            }
            self::assertEquals($old, $this->cdc->getCheckpoint());
            $before = $this->cdc->seekToGtid($gtids[2], fn(Transaction $end) => $end->getXaId() === $this->a);
            self::assertSame(0, $subscriptionCalls);
            $set = \EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet::parse($before->gtidSet);
            self::assertTrue($set->contains(\EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier::parse($gtids[1])));
            self::assertFalse($set->contains(\EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier::parse($gtids[2])));
            self::assertSame([$this->b], $this->savedIds());
            $this->cdc->seekToGtid(strtoupper($gtids[5]));
            self::assertSame([$this->b], $this->savedIds());
            $tx = $this->nextTransaction();
            self::assertSame($gtids[4], $tx->getPrepareGtid());
            self::assertSame(4, $tx->getEvents()[0]->getAfter()['id']);
            self::assertSame([], $this->savedIds());
            $after = $this->cdc->reset(afterGtid: $gtids[2]);
            $set->add(\EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier::parse($gtids[2]));
            self::assertSame((string) $set, $after->gtidSet);
            self::assertSame([], $this->savedIds());
        });
    }

    public function testFreshStartAndResetAllowPendingXaAndAskAtDecision(): void
    {
        $this->runXa(function (): void {
            $this->prepare($this->a, 1);
            $this->cdc->initialize();
            $this->cdc->reset();
            $this->sql->query("INSERT INTO {$this->table} VALUES (3,NULL)");
            $this->resolve($this->a, true);
            $seen = [];
            $this->cdc->setOnTransaction(static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->getEvents()[0]->getAfter()['id'];
            })
            ->setOnMissingXa(function (Transaction $end) use (&$seen): bool {
                $seen[] = $end->getXaId();
                $this->cdc->stop();
                return true;
            })->subscribe(StartupMode::RESUME);
            self::assertSame([3, $this->a], $seen);
        });
    }

    public function testSavepointDoesNotCommitOrReplayDiscardedRows(): void
    {
        $this->runXa(function (): void {
            $this->cdc->initialize();
            $this->sql->query("XA START {$this->a}");
            $this->sql->query("INSERT INTO {$this->table} VALUES (1,NULL)");
            $this->sql->query("SAVEPOINT s");
            $this->sql->query("INSERT INTO {$this->table} VALUES (2,NULL)");
            $this->sql->query('ROLLBACK TO SAVEPOINT s');
            $this->sql->query('RELEASE SAVEPOINT s');
            $this->sql->query("INSERT INTO {$this->table} VALUES (3,NULL)");
            $this->sql->query("XA END {$this->a}");
            $this->sql->query("XA PREPARE {$this->a}");
            $this->pending[$this->a] = true;
            // 保存点回滚后 InnoDB 仍可能持有末尾间隙锁，在首行之前插入独立事务。
            $this->sql->query("INSERT INTO {$this->table} VALUES (0,NULL)");
            self::assertSame(0, $this->nextTransaction()->getEvents()[0]->getAfter()['id']);
            $pending = $this->cdc->getPendingXaTransactions();
            self::assertCount(1, $pending);
            self::assertSame($this->a, $pending[0]['xid']);
            self::assertSame(2, $pending[0]['event_count']);
            self::assertGreaterThan(0, $pending[0]['prepared_at']);
            self::assertArrayNotHasKey('payload', $pending[0]);
            $this->resolve($this->a, true);
            $tx = $this->nextTransaction();
            self::assertSame($this->a, $tx->getXaId());
            self::assertSame($tx->getPrepareGtid(), $pending[0]['prepare_gtid']);
            self::assertSame([], $this->cdc->getPendingXaTransactions());
            self::assertSame([1, 3], array_map(fn($event) => $event->getAfter()['id'], iterator_to_array($tx->getEvents())));
            self::assertSame([], $this->savedIds());
        });
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testPreparedBeforeSubscriptionCannotBeSilentlySkipped(bool $commit): void
    {
        $this->runXa(function () use ($commit): void {
            $this->prepare($this->a, 1);
            $initial = $this->cdc->initialize();
            $this->resolve($this->a, $commit);
            $this->sql->query("INSERT INTO {$this->table} VALUES (2, NULL)");
            try {
                $this->cdc->setOnTransaction(static function (): void {
                    self::fail('缺失准备段不能交付后续事务');
                })->subscribe();
                self::fail('缺失准备段必须停止');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::XA_NOT_FOUND, $error->reason);
            }
            self::assertEquals($initial, $this->cdc->getCheckpoint());
        });
    }

    /** 所有分支共用 gtrid。准备顺序与最终提交顺序不同，每次恢复都从最新确认点继续。 */
    public function testManyPendingBranchesAgainstSourceRows(): void
    {
        $this->runXa(function (): void {
            $this->cdc->initialize();
            $ids = [];
            $expected = [];
            for ($i = 1; $i <= 32; ++$i) {
                $ids[$i] = sprintf("X'%s',X'%04x',31", bin2hex($this->table), $i);
                $this->prepare($ids[$i], $i);
                if ($i % 8 === 0) {
                    $this->sql->query("INSERT INTO {$this->table} VALUES (1000 + {$i},NULL)");
                    $expected[] = 1000 + $i;
                }
            }
            $this->sql->query('FLUSH BINARY LOGS');
            for ($i = 1; $i <= 32; ++$i) {
                $index = ($i * 13) % 32 + 1;
                $commit = $index % 4 !== 0;
                $this->resolve($ids[$index], $commit);
                $expected[] = $index;
            }
            $this->sql->query("INSERT INTO {$this->table} VALUES (9999, NULL)");
            $expected[] = 9999;
            $actual = $applied = [];
            do {
                $cdc = new MysqlCdc($this->config);
                $cdc->setOnTransaction(function (Transaction $tx) use ($cdc, &$actual, &$applied, $expected, $ids): void {
                    self::assertCount(1, $tx->getEvents());
                    $event = $tx->getEvents()[0];
                    self::assertSame(EventType::INSERT, $event->getType());
                    $id = $event->getAfter()['id'];
                    self::assertSame($expected[count($actual)], $id);
                    self::assertSame($ids[$id] ?? null, $tx->getXaId());
                    self::assertSame(isset($ids[$id]) && $id % 4 === 0, $tx->isRolledBack());
                    if ($tx->isCommitted()) {
                        $applied[] = $id;
                    }
                    $actual[] = $id;
                    if (count($actual) % 4 === 0 || $id === 9999) {
                        $cdc->stop();
                    }
                })->subscribe(StartupMode::RESUME);
                if (count($actual) === 4) {
                    self::assertCount(32, $this->savedIds());
                }
            } while (end($actual) !== 9999);
            self::assertSame($expected, $actual);
            self::assertSame([], $this->savedIds());
            self::assertCount(37, $actual);
            self::assertCount(29, $applied);
            sort($applied);
            $source = $this->sql->query("SELECT id FROM {$this->table} ORDER BY id");
            self::assertSame(array_map('intval', array_column($source, 'id')), $applied);
        });
    }
}
