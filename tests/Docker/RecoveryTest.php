<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Docker;

use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\SourceChangeType;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\SubscriptionState;
use EasySwoole\MysqlCdc\SubscriptionStatus;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Exception\TimeoutException;
use EasySwoole\Mysqli\Protocol\Connection;
use PHPUnit\Framework\Attributes\TestWith;
use Swoole\Coroutine;
use Swoole\Timer;

/** 破坏性场景只操作本测试创建的容器。独立执行，不读取 CDC_TEST_PORT。 */
final class RecoveryTest extends MySqlTestCase
{
    protected function setUp(): void
    {
        $this->config = new Config([
            'user' => 'root', 'database' => 'cdc_test', 'serverId' => 19265,
            'password' => bin2hex(random_bytes(16)), 'timeout' => 1.5,
            'sqlitePath' => tempnam(sys_get_temp_dir(), 'cdc-docker-'),
        ]);
    }

    protected function tearDown(): void
    {
        $this->removeCheckpoint();
    }

    private function docker(string ...$args): string
    {
        $process = proc_open(['docker', ...$args], [1 => ['pipe', 'w']], $pipes,
            env_vars: ['MYSQL_ROOT_PASSWORD' => $this->config->getPassword()] + getenv());
        $output = trim(stream_get_contents($pipes[1]));
        fclose($pipes[1]);
        self::assertSame(0, proc_close($process), 'Docker 命令失败');
        return $output;
    }

    private function ready(string $id): void
    {
        $port = $this->docker('port', $id, '3306/tcp');
        self::assertMatchesRegularExpression('/^127\.0\.0\.1:\d+$/D', $port);
        $this->config->setPort((int) explode(':', $port)[1]);
        $this->runInCoroutine(function (): void {
            $this->reconnectSql()->close();
        });
    }

    /** 容器初次启动及重启均等待真实 MySQL 握手成功，不能只检查端口。 */
    private function reconnectSql(): Connection
    {
        $until = microtime(true) + 80;
        do {
            $sql = new Connection($this->config);
            try {
                $sql->connect();
                return $sql;
            } catch (MySqlException $error) {
                $sql->close();
                Coroutine::sleep(0.25);
            }
        } while (microtime(true) < $until);
        throw $error;
    }

    private static function killDump(Connection $sql): void
    {
        $dump = array_values(array_filter($sql->query('SHOW PROCESSLIST'),
            static fn(array $row) => $row['Command'] === 'Binlog Dump'));
        self::assertCount(1, $dump);
        $sql->query('KILL CONNECTION ' . (int) $dump[0]['Id']);
    }

    /** S385。文件断点不持久化地址，只有活动复制流提供源信息。 */
    private static function assertFileSource(SubscriptionState $state, ?SourceInfo $active): void
    {
        self::assertNull($state->getConnectingAddress());
        self::assertEquals($active, $state->getActiveSource());
        self::assertNull($state->getDurableSource());
        self::assertSame(0, $state->getSourceChangeCount(SourceChangeType::ACTIVE));
        self::assertSame(0, $state->getSourceChangeCount(SourceChangeType::DURABLE));
    }

    #[TestWith(['8.0'])]
    #[TestWith(['8.4'])]
    public function testLiveReconnect(string $version): void
    {
        // 固定本次测试的本机端口，确保重启后订阅配置不变。
        $socket = stream_socket_server('tcp://127.0.0.1:0');
        $port = (int) explode(':', stream_socket_get_name($socket, false))[1];
        fclose($socket);
        $this->config->setPort($port);
        $id = $this->docker('create', '-p', "127.0.0.1:{$port}:3306", '-e', 'MYSQL_ROOT_PASSWORD',
            '-e', 'MYSQL_DATABASE=cdc_test', "mysql:{$version}", '--server-id=321',
            '--gtid-mode=ON', '--enforce-gtid-consistency=ON');
        try {
            $this->runInCoroutine(function () use ($id): void {
                $cdc = new MysqlCdc($this->config);
                $cdc->setOnSourceChanged(static fn() => self::fail('文件模式首次建点、同源重连和重启均不通知换源'));
                $sql = null;
                $timeout = Timer::after(120000, $cdc->stop(...));
                try {
                    $attempts = [];
                    $cdc->setOnTransaction(static fn() => self::fail('首次建点前不应交付'))
                        ->setOnDisconnect(function (DisconnectEvent $event) use ($id, $cdc, &$sql, &$attempts): bool {
                            self::assertSame(DisconnectPhase::CONNECT, $event->getPhase());
                            self::assertSame($this->config->address(), $event->getAddress());
                            self::assertFileSource($cdc->getState(), null);
                            $attempts[] = $event->getAttempts();
                            self::assertLessThanOrEqual(2, count($attempts));
                            self::assertNull($cdc->getCheckpoint());
                            if (count($attempts) === 2) {
                                $this->docker('start', $id);
                                $sql = $this->reconnectSql();
                                $sql->query('CREATE TABLE t(id INT PRIMARY KEY, n INT)');
                                Timer::after(1500, $cdc->stop(...));
                            }
                            return true;
                        })->subscribe();
                    self::assertSame([1, 2], $attempts);
                    self::assertNotNull($cdc->getCheckpoint());
                    $this->rejectUnrelatedFailures($cdc, $sql);
                    $this->replayBatch($cdc, $sql);
                    $this->renameDuringDisconnect($cdc, $sql);
                    $this->restartWithXa($cdc, $sql, $id);
                } finally {
                    $sql?->close();
                    if (Timer::exists($timeout)) {
                        Timer::clear($timeout);
                    }
                }
            });
        } finally {
            $this->docker('rm', '-f', '-v', $id);
        }
    }

    private function rejectUnrelatedFailures(MysqlCdc $cdc, Connection $sql): void
    {
        $reject = static fn() => self::fail('认证失败和用户异常不可进入重连决策');
        $bad = clone $this->config;
        $bad->setPassword('incorrect');
        try {
            (new MysqlCdc($bad))->setOnTransaction(static fn() => self::fail())
                ->setOnDisconnect($reject)
                ->subscribe();
            self::fail();
        } catch (BootstrapException $error) {
            self::assertSame(1045, $error->getPrevious()->getCode());
        }
        $old = $cdc->getCheckpoint();
        $sql->query('INSERT INTO t VALUES (0,0)');
        $failure = new TimeoutException('MySQL replication timed out');
        try {
            $cdc->setOnTransaction(static fn() => throw $failure)->setOnDisconnect($reject)->subscribe();
            self::fail();
        } catch (TimeoutException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($old, $cdc->getCheckpoint());
        $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc): void {
            self::assertSame(0, $tx->getEvents()[0]->getAfter()['id']);
            $cdc->stop();
        })->setOnDisconnect($reject)->subscribe();
    }

    private function replayBatch(MysqlCdc $cdc, Connection $sql): void
    {
        $this->config->setTransactionBufferBytes(1);
        $this->config->setCheckpointBatchSize(3);
        $this->config->setCheckpointInterval(60000);
        for ($i = 1; $i <= 5; ++$i) {
            $sql->query("INSERT INTO t VALUES ({$i}, {$i})");
        }
        $uuid = $sql->query('SELECT @@server_uuid AS uuid')[0]['uuid'];
        $source = new SourceInfo($this->config->getHost(), $this->config->getPort(), $uuid);
        $seen = $ends = $faults = [];
        $cdc->setOnTransaction(static function (Transaction $tx) use ($sql, $cdc, $source, &$seen, &$ends): void {
            $key = $tx->getEvents()[0]->getAfter()['id'];
            $seen[] = $key;
            $state = $cdc->getState();
            self::assertSame(SubscriptionStatus::PROCESSING, $state->getStatus());
            self::assertFileSource($state, $source);
            self::assertSame(count($seen) > 5 ? 1 : 0, $state->getReconnectCount());
            self::assertSame(0, $state->getReconnectAttempts());
            self::assertNotNull($state->getLastEventTime());
            $ends[$key] = $tx->getEndPosition();
            if (count($seen) === 5) {
                self::killDump($sql);
            }
            if ($key === 6) {
                $cdc->stop();
                self::assertSame(SubscriptionStatus::STOPPING, $cdc->getState()->getStatus());
                self::assertFileSource($cdc->getState(), $source);
            }
        })
        ->setOnDisconnect(function (DisconnectEvent $event) use ($cdc, $sql, &$ends, &$faults): bool {
            $faults[] = [$event->getAttempts(), $event->getPhase()];
            self::assertSame($this->config->address(), $event->getAddress());
            self::assertCount(1, $faults, $event->getException()->getMessage());
            $state = $cdc->getState();
            self::assertSame(SubscriptionStatus::RECONNECTING, $state->getStatus());
            self::assertFileSource($state, null);
            self::assertSame(0, $state->getPendingTransactionCount());
            self::assertSame(1, $state->getReconnectAttempts());
            self::assertSame(0, $state->getReconnectCount());
            self::assertEquals($state->getProcessedPosition(), $state->getDurablePosition());
            self::assertSame($ends[3], $state->getDurablePosition()->position);
            self::assertSame($ends[3], $cdc->getCheckpoint()->position);
            foreach ([$cdc, new MysqlCdc($this->config)] as $other) {
                try {
                    $other->initialize();
                    self::fail('重连等待期间不能接管订阅');
                } catch (SubscriptionLockedException $error) {
                    self::assertNotEmpty($error->getMessage());
                }
            }
            $sql->query('INSERT INTO t VALUES (6,6)');
            Coroutine::sleep(0.01);
            return true;
        })->subscribe();
        self::assertSame([[1, DisconnectPhase::SUBSCRIBE]], $faults);
        self::assertSame(SubscriptionStatus::IDLE, $cdc->getState()->getStatus());
        self::assertFileSource($cdc->getState(), null);
        self::assertSame([1, 2, 3, 4, 5, 4, 5, 6], $seen);
        self::assertSame($ends[6], $cdc->initialize(StartupMode::RESUME)->position);
    }

    private function renameDuringDisconnect(MysqlCdc $cdc, Connection $sql): void
    {
        $this->config->setCheckpointBatchSize(1);
        $sql->query('INSERT INTO t VALUES (7,7)');
        $seen = [];
        $cdc->setOnTransaction(static function (Transaction $tx) use ($sql, $cdc, &$seen, &$end): void {
            $seen[] = $tx->isDdl() ? 'DDL' : $tx->getEvents()[0]->getAfter();
            if (count($seen) === 1) {
                $end = $tx->getEndPosition();
                self::killDump($sql);
            } elseif (count($seen) === 4) {
                $cdc->stop();
            }
        })
        ->setOnDisconnect(static function (DisconnectEvent $event) use ($sql, $cdc, &$end): bool {
            self::assertSame(DisconnectPhase::SUBSCRIBE, $event->getPhase());
            self::assertSame($end, $cdc->getCheckpoint()->position);
            $sql->query('INSERT INTO t VALUES (8,8)');
            $sql->query('ALTER TABLE t RENAME COLUMN n TO amount');
            $sql->query('INSERT INTO t VALUES (9,9)');
            return true;
        })->subscribe();
        self::assertSame([['id' => 7, 'n' => 7], ['id' => 8, 'n' => 8], 'DDL', ['id' => 9, 'amount' => 9]], $seen);
        self::assertEquals($cdc->getCheckpoint(), $cdc->initialize(StartupMode::RESUME));
    }

    private function restartWithXa(MysqlCdc $cdc, Connection &$sql, string $id): void
    {
        $sql->query("XA START 'resume'");
        $sql->query('INSERT INTO t VALUES (10,10)');
        $sql->query("XA END 'resume'");
        $sql->query("XA PREPARE 'resume'");
        $sql->query('INSERT INTO t VALUES (11,11)');
        $seen = [];
        $cdc->setOnTransaction(function (Transaction $tx) use ($cdc, $id, &$seen): void {
            $seen[] = $tx->getEvents()[0]->getAfter()['id'];
            if (count($seen) === 1) {
                $this->docker('restart', '-t', '40', $id);
            } else {
                self::assertTrue($tx->isXa());
                $cdc->stop();
            }
        })
        ->setOnDisconnect(function (DisconnectEvent $event) use ($cdc, &$sql): bool {
            self::assertSame(DisconnectPhase::SUBSCRIBE, $event->getPhase(), $event->getException()->getMessage());
            self::assertSame($this->config->address(), $event->getAddress());
            self::assertFileSource($cdc->getState(), null);
            self::assertCount(1, $cdc->getPendingXaTransactions());
            $sql->close();
            $sql = $this->reconnectSql();
            $sql->query("XA COMMIT 'resume'");
            return true;
        })->subscribe();
        self::assertSame([11, 10], $seen);
        self::assertSame([], $cdc->getPendingXaTransactions());
        self::assertEquals($cdc->getCheckpoint(), $cdc->initialize(StartupMode::RESUME));
    }

    private function connected(callable $test): void
    {
        $this->runInCoroutine(function () use ($test): void {
            $sql = new Connection($this->config);
            $sql->connect();
            try {
                $test($sql, new MysqlCdc($this->config));
            } finally {
                $sql->close();
            }
        });
    }

    #[TestWith(['8.0'])]
    #[TestWith(['8.4'])]
    public function testHistoryAndIdleRestart(string $version): void
    {
        $args = $version === '8.4' ? ['--gtid-mode=ON', '--enforce-gtid-consistency=ON', '--binlog-checksum=NONE'] : [];
        $id = $this->docker('run', '-d', '-p', '127.0.0.1::3306', '-e', 'MYSQL_ROOT_PASSWORD',
            '-e', 'MYSQL_DATABASE=cdc_test', "mysql:{$version}", '--server-id=321', ...$args);
        try {
            $this->ready($id);
            $this->connected(function (Connection $sql, MysqlCdc $cdc) use ($version): void {
                $reset = $version === '8.0' ? 'RESET MASTER' : 'RESET BINARY LOGS AND GTIDS';
                $sql->query('CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT)');
                $sql->query($reset);
                $sql->query('INSERT INTO t VALUES (1,10,20)');
                $old = $cdc->initialize();
                $sql->query('ALTER TABLE t MODIFY b INT AFTER id');
                $sql->query($reset);
                $sql->query('INSERT INTO t VALUES (2,20,10)');
                $status = $sql->query($version === '8.0' ? 'SHOW MASTER STATUS' : 'SHOW BINARY LOG STATUS')[0];
                self::assertSame([$old->file, $old->position], [$status['File'], (int) $status['Position']]);
                $sql->query('INSERT INTO t VALUES (3,30,40)');
                // S160。人工重建日志后，先对齐下游，再显式以新结构重建起点。
                $fresh = $cdc->reset();
                self::assertGreaterThan($old->position, $fresh->position);
                self::assertSame([], $cdc->getPendingXaTransactions());
                $sql->query("XA START 'restart'");
                $sql->query('INSERT INTO t VALUES (4,40,50)');
                $sql->query("XA END 'restart'");
                $sql->query("XA PREPARE 'restart'");
                $sql->query('INSERT INTO t VALUES (5,60,70)');
                $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc): void {
                    self::assertSame(['id'=>5, 'b'=>60, 'a'=>70], $tx->getEvents()[0]->getAfter());
                    $cdc->stop();
                })->subscribe();
                self::assertCount(1, $cdc->getPendingXaTransactions());
            });

            $this->docker('restart', '-t', '40', $id);
            $this->ready($id);
            $this->connected(function (Connection $sql, MysqlCdc $cdc): void {
                $old = $cdc->initialize(StartupMode::RESUME);
                $timer = Timer::after(1300, $cdc->stop(...));
                try {
                    $cdc->setOnTransaction(static fn() => self::fail('重启后的空闲轮转不得产生回调'))->subscribe();
                } finally {
                    if (Timer::exists($timer)) {
                        Timer::clear($timer);
                    }
                }
                $saved = $cdc->getCheckpoint();
                self::assertNotSame($old->file, $saved->file);
                $head = $sql->query("SHOW BINLOG EVENTS IN '{$saved->file}' LIMIT 2");
                self::assertSame('Previous_gtids', $head[1]['Event_type']);
                self::assertSame((int) $head[1]['End_log_pos'], $saved->position);
                self::assertMatchesRegularExpression('/^binlog\.\d+$/D', $saved->file);
                $sql->query("PURGE BINARY LOGS TO '{$saved->file}'");
                self::assertNotContains($old->file, array_column($sql->query('SHOW BINARY LOGS'), 'Log_name'));
                $sql->query("XA COMMIT 'restart'");
                $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc): void {
                    self::assertSame(['id'=>4, 'b'=>40, 'a'=>50], $tx->getEvents()[0]->getAfter());
                    $cdc->stop();
                })->subscribe(StartupMode::RESUME);
                self::assertSame([], $cdc->getPendingXaTransactions());
                self::assertEquals($cdc->getCheckpoint(), $cdc->initialize(StartupMode::RESUME));
            });

            // 模拟非正常关闭，旧文件可能只有最后一笔业务事务，没有 STOP。
            $this->docker('kill', $id);
            $this->docker('start', $id);
            $this->ready($id);
            $this->connected(function (Connection $sql, MysqlCdc $cdc): void {
                $old = $cdc->getCheckpoint();
                $timer = Timer::after(1200, $cdc->stop(...));
                try {
                    $cdc->setOnTransaction(static fn() => self::fail('源端崩溃重启后不应重复交付'))->subscribe();
                } finally {
                    if (Timer::exists($timer)) {
                        Timer::clear($timer);
                    }
                }
                self::assertNotSame($old->file, $cdc->getCheckpoint()->file);
                $sql->query('INSERT INTO t VALUES (6,70,80)');
                $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc): void {
                    self::assertSame(['id'=>6, 'b'=>70, 'a'=>80], $tx->getEvents()[0]->getAfter());
                    $cdc->stop();
                })->subscribe(StartupMode::RESUME);
            });
        } finally {
            $this->docker('rm', '-f', '-v', $id);
        }
    }
}
