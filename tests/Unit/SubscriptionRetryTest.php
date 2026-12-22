<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\SubscriptionRetry;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Exception\ProtocolException;
use EasySwoole\Mysqli\Exception\TimeoutException;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;
use Swoole\Coroutine;
use Swoole\Timer;
use Throwable;

use function Swoole\Coroutine\run;

final class SubscriptionRetryTest extends SubscriptionTestCase
{
    private SubscriptionRetry $retry;

    protected function setUp(): void
    {
        parent::setUp();
        $this->retry = new SubscriptionRetry(StartupMode::AUTO);
    }

    /** 在输入流内抛出，业务回调和解析器的异常不经过这里。 */
    private function interrupt(Throwable $fault, array $events = []): Throwable
    {
        $source = (static function () use ($events, $fault) {
            yield from $events;
            throw $fault;
        })();
        try {
            iterator_to_array($this->retry->watch($source));
            self::fail();
        } catch (Throwable $error) {
            self::assertSame($fault, $error);
            return $error;
        }
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testAttemptsResetOnlyAfterProgress(bool $heartbeat): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $decoder = new EventDecoder(Checksum::CRC32);
        $prefix = [$decoder->decode(hex2bin($lines[12])), $decoder->decode(hex2bin($lines[13]))];
        $progress = $heartbeat ? self::event(EventType::HEARTBEAT, 'log.1', 800) : $this->query();
        $seen = [];
        $again = static function (DisconnectEvent $event) use (&$seen): bool {
            $seen[] = [$event->getAttempts(), $event->getPhase()];
            return true;
        };
        $connect = new BootstrapException('启动失败', 0, new MySqlException('MySQL connect failed: refused', 61));
        $this->retry->retry($this->interrupt($connect), $this->session, $again);
        $this->retry->retry($this->interrupt(new TimeoutException('MySQL query timed out')), $this->session, $again);
        $this->retry->retry($this->interrupt(new ReplicationEndedException(), $prefix), $this->session, $again);
        $this->retry->retry($this->interrupt(new MySqlException('MySQL replication failed: socket I/O failed'),
            [...$prefix, $progress]), $this->session, $again);
        self::assertSame([[1, DisconnectPhase::CONNECT], [2, DisconnectPhase::INITIALIZE],
            [3, DisconnectPhase::SUBSCRIBE], [1, DisconnectPhase::SUBSCRIBE]], $seen);
    }

    #[TestWith([false])]
    #[TestWith([1])]
    #[TestWith([null])]
    public function testDeclinePreservesOriginalException(mixed $answer): void
    {
        $fault = $this->interrupt(new TimeoutException('read'));
        $seen = null;
        try {
            $this->retry->retry($fault, $this->session, static function (DisconnectEvent $event) use ($answer, &$seen) {
                $seen = $event->getException();
                return $answer;
            });
            self::fail();
        } catch (TimeoutException $error) {
            self::assertSame($fault, $error);
            self::assertSame($fault, $seen);
        }
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testStopWinsAfterNormalReturn(bool $answer): void
    {
        $fault = $this->interrupt(new RuntimeException('shutdown', 1053));
        self::assertFalse($this->retry->retry($fault, $this->session, function () use ($answer): bool {
            $this->session->stop();
            return $answer;
        }));
        $fault = $this->interrupt(new TimeoutException('read'));
        self::assertFalse($this->retry->retry($fault, $this->session, static fn() => self::fail()));
    }

    public function testDecisionErrorWinsEvenAfterStop(): void
    {
        $decision = new RuntimeException('告警失败');
        $fault = $this->interrupt(new TimeoutException('read'));
        try {
            $this->retry->retry($fault, $this->session, function () use ($decision): void {
                $this->session->stop();
                throw $decision;
            });
            self::fail();
        } catch (RuntimeException $error) {
            self::assertSame($decision, $error);
        }
    }

    public function testNonTransportErrorsNeverAsk(): void
    {
        foreach ([
            new MySqlException('Access denied', 1045), new MySqlException('TLS certificate verification failed'),
            new MySqlException('MySQL TLS handshake failed: certificate rejected'),
            new ProtocolException('MySQL replication failed: corrupt'),
            new RuntimeException('缺失 binlog', 1236), new RuntimeException('校验前缀超时'),
            new CheckpointException(CheckpointError::HISTORY_MISMATCH, '历史不符'),
            new CheckpointException(CheckpointError::STORAGE_ERROR, '存储故障'),
        ] as $fault) {
            $this->assertUnrecognized($this->interrupt($fault));
        }
    }

    private function assertUnrecognized(Throwable $error): void
    {
        try {
            $this->retry->retry($error, $this->session, static fn() => self::fail('禁止重连'));
            self::fail();
        } catch (Throwable $actual) {
            self::assertSame($error, $actual);
        }
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testUserNetworkErrorsAreNotSourceFailures(bool $missing): void
    {
        $fault = new TimeoutException('MySQL replication timed out');
        $throw = static fn() => throw $fault;
        $input = [$this->query($missing ? "XA ROLLBACK X'61',X'',1" : 'CREATE TABLE t (id INT)')];
        try {
            $this->session->run($this->initial, $this->retry->watch($input), $this->store, $throw, $throw);
            self::fail();
        } catch (TimeoutException $error) {
            self::assertSame($fault, $error);
            $this->assertUnrecognized($error);
        }
        self::assertSame([], $this->writes());
    }

    public function testBrokenTransactionIsRebuiltFromCheckpoint(): void
    {
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $start = $this->store->load();
        $events = [$this->query('BEGIN'), ...$this->insert('t', 1), $this->query('COMMIT')];
        $stream = (static function () use ($events) {
            yield from array_slice($events, 0, 3);
            throw new TimeoutException('read');
        })();
        try {
            (new SubscriptionSession())->run($start, $this->retry->watch($stream), $this->store,
                static fn() => self::fail('半笔事务不能交付'));
            self::fail();
        } catch (TimeoutException $error) {
            self::assertTrue($this->retry->retry($error, $this->session, static fn() => true));
        }
        self::assertSame([$start->position], $this->writes());
        $rows = [];
        (new SubscriptionSession())->run($this->store->load(), $this->retry->watch($events), $this->store,
            static function ($tx) use (&$rows): void {
                $rows[] = $tx->getEvents()[0]->getAfter();
            });
        self::assertSame([['id' => 1]], $rows);
        self::assertSame([$start->position, $this->position], $this->writes());
    }

    /** 绑定本机未监听端口制造真实拒绝连接，不依赖外部 MySQL。 */
    private function offline(callable $test): void
    {
        $socket = stream_socket_server('tcp://127.0.0.1:0', $errno, $error, STREAM_SERVER_BIND);
        self::assertIsResource($socket);
        $port = (int) explode(':', stream_socket_get_name($socket, false))[1];
        $config = new Config(['port' => $port, 'database' => 'test', 'serverId' => 1234, 'maxConnectTime' => 0.1,
            'sqlitePath' => $this->store->path]);
        $cdc = new MysqlCdc($config);
        $this->store->close();
        $failure = null;
        try {
            run(static function () use ($test, $cdc, &$failure): void {
                try {
                    $test($cdc);
                } catch (Throwable $error) {
                    $failure = $error;
                }
            });
            if ($failure !== null) {
                throw $failure;
            }
            // 各种退出路径都必须释放文件锁。
            $cdc->clear();
        } finally {
            fclose($socket);
            @unlink($this->store->path . '.lock');
        }
    }

    public function testAutoCannotReinitializeAfterSeeingCheckpoint(): void
    {
        $this->offline(function (MysqlCdc $cdc): void {
            $calls = 0;
            try {
                $cdc->subscribe(static fn() => self::fail(), onDisconnect: function (DisconnectEvent $event) use (&$calls): bool {
                    self::assertSame(1, ++$calls);
                    self::assertSame(DisconnectPhase::CONNECT, $event->getPhase());
                    self::assertInstanceOf(BootstrapException::class, $event->getException());
                    // 模拟源端不可达期间，本地持久化状态丢失。
                    $this->store->clear();
                    $this->store->close();
                    return true;
                });
                self::fail();
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::NOT_FOUND, $error->reason);
            }
            self::assertSame(1, $calls);
        });
    }

    public function testExternalStopDuringBackoff(): void
    {
        $this->offline(static function (MysqlCdc $cdc): void {
            $calls = 0;
            $cdc->subscribe(static fn() => self::fail(), onDisconnect: static function () use ($cdc, &$calls): bool {
                self::assertSame(1, ++$calls);
                Timer::after(2, $cdc->stop(...));
                Coroutine::sleep(0.02);
                return true;
            });
            self::assertSame(1, $calls);
        });
    }

    #[TestWith(['subscribe'])]
    #[TestWith(['initialize'])]
    #[TestWith(['events'])]
    #[TestWith(['rows'])]
    #[TestWith(['seekToGtid'])]
    public function testNoPolicyPropagatesFirstFailure(string $method): void
    {
        $this->offline(static function (MysqlCdc $cdc) use ($method): void {
            try {
                match ($method) {
                    'subscribe' => $cdc->subscribe(static fn() => self::fail()),
                    'initialize' => $cdc->initialize(),
                    'events' => $cdc->events()->current(),
                    'rows' => $cdc->rows()->current(),
                    'seekToGtid' => $cdc->seekToGtid('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1'),
                };
                self::fail();
            } catch (BootstrapException $error) {
                self::assertInstanceOf(MySqlException::class, $error->getPrevious());
            }
        });
    }
}
