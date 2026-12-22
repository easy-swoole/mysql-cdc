<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Docker;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use PHPUnit\Framework\Attributes\TestWith;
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
        $until = microtime(true) + 80;
        do {
            if (@stream_socket_client('tcp://' . $port, $errno, $error, 0.5)) {
                $ready = false;
                $this->runInCoroutine(function () use (&$ready): void {
                    $connection = new Connection($this->config);
                    try {
                        $connection->connect();
                        $ready = true;
                    } catch (\Throwable) {
                        // 容器首次初始化时端口可能先于数据库就绪。
                    } finally {
                        $connection->close();
                    }
                });
                if ($ready) {
                    return;
                }
            }
            usleep(400000);
        } while (microtime(true) < $until);
        self::fail('MySQL 容器未就绪');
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
                foreach ([StartupMode::AUTO, StartupMode::RESUME] as $mode) {
                    try {
                        if ($mode === StartupMode::AUTO) {
                            $cdc->initialize($mode);
                        } else {
                            $cdc->subscribe(static fn() => self::fail('历史变化时禁止交付'), $mode);
                        }
                        self::fail('同名文件同位点的不同历史必须拒绝');
                    } catch (CheckpointException $error) {
                        self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
                    }
                    self::assertEquals($old, $cdc->getCheckpoint());
                }
                $cdc->reset();
                $sql->query("XA START 'restart'");
                $sql->query('INSERT INTO t VALUES (4,40,50)');
                $sql->query("XA END 'restart'");
                $sql->query("XA PREPARE 'restart'");
                $sql->query('INSERT INTO t VALUES (5,60,70)');
                $cdc->subscribe(static function (Transaction $tx) use ($cdc): void {
                    self::assertSame(['id'=>5, 'b'=>60, 'a'=>70], $tx->getEvents()[0]->getAfter());
                    $cdc->stop();
                });
                self::assertCount(1, $cdc->getPendingXaTransactions());
            });

            $this->docker('restart', '-t', '40', $id);
            $this->ready($id);
            $this->connected(function (Connection $sql, MysqlCdc $cdc): void {
                $old = $cdc->initialize(StartupMode::RESUME);
                $timer = Timer::after(1300, $cdc->stop(...));
                try {
                    $cdc->subscribe(static fn() => self::fail('重启后的空闲轮转不得产生回调'));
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
                $cdc->subscribe(static function (Transaction $tx) use ($cdc): void {
                    self::assertSame(['id'=>4, 'b'=>40, 'a'=>50], $tx->getEvents()[0]->getAfter());
                    $cdc->stop();
                }, StartupMode::RESUME);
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
                    $cdc->subscribe(static fn() => self::fail('源端崩溃重启后不应重复交付'));
                } finally {
                    if (Timer::exists($timer)) {
                        Timer::clear($timer);
                    }
                }
                self::assertNotSame($old->file, $cdc->getCheckpoint()->file);
                $sql->query('INSERT INTO t VALUES (6,70,80)');
                $cdc->subscribe(static function (Transaction $tx) use ($cdc): void {
                    self::assertSame(['id'=>6, 'b'=>70, 'a'=>80], $tx->getEvents()[0]->getAfter());
                    $cdc->stop();
                }, StartupMode::RESUME);
            });
        } finally {
            $this->docker('rm', '-f', '-v', $id);
        }
    }
}
