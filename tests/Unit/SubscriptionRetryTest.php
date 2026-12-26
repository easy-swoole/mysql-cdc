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
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use EasySwoole\MysqlCdc\Runtime\SubscriptionMonitor;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionRetry;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSources;
use EasySwoole\MysqlCdc\SubscriptionStatus;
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
    private TransportFailure $transport;
    private SubscriptionRetry $retry;
    private SubscriptionMonitor $monitor;

    protected function setUp(): void
    {
        parent::setUp();
        $this->monitor = new SubscriptionMonitor();
        $this->transport = new TransportFailure($this->monitor->connecting(...));
        $sources = new SubscriptionSources();
        $sources->select(new Config(['host' => 'mysql-a', 'port' => 3307]), null);
        $this->retry = new SubscriptionRetry($this->monitor, $this->transport, $sources);
    }

    public function testReceivedCountersExcludeHandshakeHeartbeatsAndSyntheticRotations(): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $decoder = new EventDecoder(Checksum::CRC32);
        $prefix = [$decoder->decode(hex2bin($lines[0])), $decoder->decode(hex2bin($lines[1])),
            self::event(EventType::HEARTBEAT, self::FILE, $this->position)];
        $physical = [$this->query('BEGIN'), $this->query('COMMIT'),
            $this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.2'),
            $decoder->decode(hex2bin($lines[13])), $decoder->decode(hex2bin($lines[14]))];
        $stream = $this->retry->watch([...$prefix, ...$physical,
            self::event(EventType::ROTATE, pack('P', 4) . 'log.3', 0)]);
        foreach ($stream as $i => $event) {
            if ($i === 2) {
                self::assertSame(0, $this->monitor->snapshot()->getReceivedEvents());
                self::assertNotNull($this->monitor->snapshot()->getLastHeartbeatTime());
            }
        }
        $state = $this->monitor->snapshot();
        self::assertSame(count($physical), $state->getReceivedEvents());
        self::assertSame(array_sum(array_map(static fn($event) => strlen($event->raw), $physical)),
            $state->getReceivedBytes());
    }

    /** S362。模拟轮转本身不记入物理计量，后续文件头是首个真实事件。 */
    public function testNewFileFormatUpdatesBytesCountAndEventTimeTogether(): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $decoder = new EventDecoder(Checksum::CRC32);
        $format = $decoder->decode(hex2bin($lines[13]));
        $events = [$decoder->decode(hex2bin($lines[0])), $decoder->decode(hex2bin($lines[1])),
            self::event(EventType::ROTATE, pack('P', 4) . 'log.2', $this->position, 0x20), $format,
            self::event(EventType::HEARTBEAT, 'log.2', $format->nextPosition)];
        foreach ($this->retry->watch($events) as $i => $event) {
            $state = $this->monitor->snapshot();
            if ($i === 2) {
                self::assertNull($state->getLastEventTime());
                self::assertSame(0, $state->getReceivedEvents());
            } elseif ($i === 3) {
                $time = $state->getLastEventTime();
                self::assertNotNull($time);
                self::assertNull($state->getLastHeartbeatTime());
            }
        }
        self::assertNotNull($state->getLastHeartbeatTime());
        self::assertSame($time, $state->getLastEventTime());
        self::assertSame(1, $state->getReceivedEvents());
        self::assertSame(strlen($format->raw), $state->getReceivedBytes());
    }

    private function retry(Throwable $error, callable $callback): bool
    {
        $action = $this->retry->decide($error, $this->session->isStopping(...), $callback);
        if ($action === null) {
            return false;
        }
        $this->monitor->retrying();
        return true;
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
        $again = function (DisconnectEvent $event) use (&$seen): bool {
            $state = $this->monitor->snapshot();
            self::assertSame(SubscriptionStatus::RECONNECTING, $state->getStatus());
            self::assertSame(count($seen), $state->getReconnectCount());
            self::assertSame($event->getAttempts(), $this->retry->attempts());
            self::assertSame(['host' => 'mysql-a', 'port' => 3307], $event->getAddress());
            $seen[] = [$event->getAttempts(), $event->getPhase()];
            return true;
        };
        $connect = $this->connectFailure(new MySqlException('MySQL connect failed: refused', 61));
        $this->retry($this->interrupt($connect), $again);
        $this->retry($this->interrupt(new TimeoutException('MySQL query timed out')), $again);
        $this->retry($this->interrupt(new ReplicationEndedException(), $prefix), $again);
        $this->retry($this->interrupt(new MySqlException('MySQL replication failed: socket I/O failed'),
            [...$prefix, $progress]), $again);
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
            $this->retry($fault, static function (DisconnectEvent $event) use ($answer, &$seen) {
                $seen = $event->getException();
                return $answer;
            });
            self::fail();
        } catch (MySqlException $error) {
            self::assertSame($fault, $error);
            self::assertSame($fault, $seen);
        }
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testStopWinsAfterNormalReturn(bool $answer): void
    {
        $fault = $this->interrupt(new RuntimeException('shutdown', 1053));
        self::assertFalse($this->retry($fault, function () use ($answer): bool {
            $this->stopping = true;
            return $answer;
        }));
        $fault = $this->interrupt(new TimeoutException('read'));
        self::assertFalse($this->retry($fault, static fn() => self::fail()));
    }

    /** S363。读包时停止与源端 EOF 同时到达，已处理的批次不能在异常路径补写。 */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testStopDuringFailedReadLeavesPendingBatchUnconfirmed(bool $registered): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $base = $this->store->load();
        $session = new SubscriptionSession(batchSize: 3, intervalMs: 60000, monitor: $this->monitor,
            stopping: fn() => $this->stopping);
        $source = (function () {
            yield $this->query('BEGIN');
            yield from $this->insert('t', 1);
            yield $this->query('COMMIT');
            self::assertSame(1, $this->monitor->snapshot()->getPendingTransactionCount());
            $this->stopping = true;
            throw new ReplicationEndedException();
        })();
        $calls = 0;
        try {
            $session->subscribe($base, $this->retry->watch($source), $this->store,
                new SubscriptionOptions(static function () use (&$calls): void {
                    ++$calls;
                }));
            self::fail('源端 EOF 必须交给重连决策');
        } catch (ReplicationEndedException $error) {
            $policy = $registered ? static fn() => self::fail('停止后不应调用断线回调') : null;
            self::assertNull($this->retry->decide($error, $session->isStopping(...), $policy));
        }
        self::assertSame(1, $calls);
        self::assertSame([$base->position], $this->writes());
        self::assertEquals($base, $this->store->load());
    }

    public function testStopCannotSuppressAnUnrelatedError(): void
    {
        $this->interrupt(new TimeoutException('read'));
        $this->stopping = true;
        $this->assertUnrecognized(new TimeoutException('read'));
    }

    public function testDecisionErrorWinsEvenAfterStop(): void
    {
        $decision = new RuntimeException('告警失败');
        $fault = $this->interrupt(new TimeoutException('read'));
        try {
            $this->retry($fault, function () use ($decision): void {
                $this->stopping = true;
                throw $decision;
            });
            self::fail();
        } catch (RuntimeException $error) {
            self::assertSame($decision, $error);
        }
    }

    private function connectFailure(MySqlException $cause, bool $wrap = true): BootstrapException|MySqlException
    {
        try {
            TransportFailure::connect($this->transport, static fn() => throw $cause);
            self::fail();
        } catch (MySqlException $error) {
            return $wrap ? new BootstrapException('启动失败', 0, $error) : $error;
        }
    }

    /** S217。相同错误码和文案按异常对象归因。 */
    public function testConnectAndQueryAreClassifiedIndependently(): void
    {
        $this->monitor->subscribing();
        $cause = new MySqlException('full', 1040);
        try {
            TransportFailure::connect($this->transport, function () use ($cause): void {
                self::assertSame(SubscriptionStatus::CONNECTING, $this->monitor->snapshot()->getStatus());
                throw $cause;
            });
            self::fail();
        } catch (MySqlException $error) {
            $wrapped = new BootstrapException('采集失败', 0, $error);
        }
        $this->assertUnrecognized($this->interrupt(new MySqlException('full', 1040)));
        self::assertTrue($this->retry($this->interrupt($wrapped), static function (DisconnectEvent $event) use ($cause, $wrapped): bool {
            self::assertSame($wrapped, $event->getException());
            self::assertSame($cause, $event->getException()->getPrevious());
            self::assertSame(DisconnectPhase::CONNECT, $event->getPhase());
            self::assertSame(1, $event->getAttempts());
            return true;
        }));
    }

    /** S218。回调中的位置不含当前事务，重连等待期间仅暴露已落盘进度。 */
    public function testMonitorDropsPendingPositionsBeforeRetryDecision(): void
    {
        $create = $this->query(str_pad('CREATE TABLE t (id INT)', 500 - $this->position - 37));
        $this->session->subscribe($this->initial, [$create], $this->store);
        $base = $this->store->load();
        self::assertSame(500, $base->position);
        $this->monitor->restored($base);
        $session = new SubscriptionSession(batchSize: 3, intervalMs: 60000, monitor: $this->monitor);
        $stream = (function () {
            foreach ([1, 2] as $id) {
                yield $this->query('BEGIN');
                yield from $this->insert('t', $id);
                yield $this->query('COMMIT');
            }
            throw new TimeoutException('read');
        })();
        $seen = [];
        try {
            $session->subscribe($base, $this->retry->watch($stream), $this->store,
                new SubscriptionOptions(function () use (&$seen): void {
                    $seen[] = $this->monitor->snapshot();
                }));
            self::fail('必须遇到传输中断');
        } catch (TimeoutException $error) {
            self::assertTrue($this->retry($error, function (): bool {
                $state = $this->monitor->snapshot();
                self::assertSame(SubscriptionStatus::RECONNECTING, $state->getStatus());
                self::assertSame(500, $state->getProcessedPosition()->position);
                self::assertSame(500, $state->getDurablePosition()->position);
                self::assertSame(0, $state->getPendingTransactionCount());
                return true;
            }));
        }
        self::assertCount(2, $seen);
        self::assertSame(500, $seen[0]->getProcessedPosition()->position);
        self::assertSame(SubscriptionStatus::PROCESSING, $seen[1]->getStatus());
        self::assertSame(661, $seen[1]->getProcessedPosition()->position);
        self::assertSame(500, $seen[1]->getDurablePosition()->position);
        self::assertSame(1, $seen[1]->getPendingTransactionCount());
        self::assertSame(1, $this->monitor->snapshot()->getReconnectCount());
        self::assertSame(SubscriptionStatus::STOPPING, $this->monitor->snapshot(true)->getStatus());
        self::assertEquals($base, $this->store->load());
    }

    public function testDisconnectClassificationUsesOperationNotMessage(): void
    {
        $main = $this->connectFailure(new MySqlException('shutdown', 1053));
        $seen = [];
        $again = function (DisconnectEvent $event) use (&$seen): bool {
            $state = $this->monitor->snapshot();
            self::assertSame(SubscriptionStatus::RECONNECTING, $state->getStatus());
            self::assertSame(count($seen), $state->getReconnectCount());
            self::assertSame($event->getAttempts(), $this->retry->attempts());
            $seen[] = $event->getPhase();
            return true;
        };
        foreach ([$main, $this->connectFailure(new MySqlException('full', 1040)),
            $this->connectFailure(new TimeoutException('deadline')), new MySqlException('shutdown', 1053),
            new MySqlException('killed', 3169)] as $fault) {
            $this->retry($this->interrupt($fault), $again);
        }
        self::assertSame([...array_fill(0, 3, DisconnectPhase::CONNECT), DisconnectPhase::INITIALIZE,
            DisconnectPhase::INITIALIZE], $seen);
        foreach ([1040, 1317] as $code) {
            $this->assertUnrecognized($this->interrupt(new MySqlException('MySQL query failed: interrupted', $code)));
        }
        $this->assertUnrecognized($this->connectFailure(new MySqlException('credentials', 1045)));
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $format = (new EventDecoder(Checksum::CRC32))->decode(hex2bin($lines[13]));
        foreach ([1317, 3169] as $code) {
            $error = $this->interrupt(new RuntimeException('replication', $code), [$format]);
            $this->retry($error, $again);
            self::assertSame(DisconnectPhase::SUBSCRIBE, end($seen));
        }
        $this->assertUnrecognized($this->interrupt(new RuntimeException('replication', 1040), [$format]));
    }

    #[TestWith([1040])]
    #[TestWith([1053])]
    public function testReplicationHandshakeUsesConnectPhase(int $code): void
    {
        $cause = new RuntimeException('handshake', $code);
        try {
            TransportFailure::connect($this->transport, static fn() => throw $cause);
            self::fail();
        } catch (RuntimeException $error) {
            self::assertSame($cause, $error);
            $this->retry($this->interrupt($error), static function (DisconnectEvent $event): bool {
                self::assertSame(DisconnectPhase::CONNECT, $event->getPhase());
                return true;
            });
        }
    }

    /** S400。采集连接包装驱动异常，复制连接直接抛出原异常。 */
    #[TestWith([true])]
    #[TestWith([false])]
    public function testTlsHandshakeRetryRequiresConnectAndNetworkFailure(bool $wrap): void
    {
        $reset = 'MySQL TLS handshake failed: Connection reset by peer';
        foreach ([
            new MySqlException($reset, SOCKET_ECONNRESET),
            new TimeoutException('MySQL TLS handshake timed out', SOCKET_ETIMEDOUT),
        ] as $cause) {
            $fault = $this->connectFailure($cause, $wrap);
            self::assertTrue($this->retry($this->interrupt($fault), static function (DisconnectEvent $event) use ($fault): bool {
                self::assertSame(DisconnectPhase::CONNECT, $event->getPhase());
                self::assertSame($fault, $event->getException());
                return true;
            }));
        }
        foreach ([
            new MySqlException('MySQL TLS certificate verification failed'),
            new MySqlException('MySQL TLS handshake failed: certificate rejected', SWOOLE_ERROR_SSL_VERIFY_FAILED),
            new MySqlException($reset, 0),
            new MySqlException('MySQL TLS handshake failed: unknown error', 1053),
            new ProtocolException($reset, SOCKET_ECONNRESET),
        ] as $cause) {
            $this->assertUnrecognized($this->interrupt($this->connectFailure($cause, $wrap)));
        }
        // 同样的异常在握手之外出现，不能仅凭文案和错误码判定为断线。
        $this->assertUnrecognized($this->interrupt(new MySqlException($reset, SOCKET_ECONNRESET)));
    }

    public function testNonTransportErrorsNeverAsk(): void
    {
        foreach ([
            new MySqlException('Access denied', 1045), new MySqlException('TLS certificate verification failed'),
            new MySqlException('MySQL TLS handshake failed: certificate rejected'),
            new ProtocolException('MySQL replication failed: corrupt'),
            new RuntimeException('缺失 binlog', 1236), new RuntimeException('有限扫描无进展'),
            new CheckpointException(CheckpointError::HISTORY_MISMATCH, '历史不符'),
            new CheckpointException(CheckpointError::STORAGE_ERROR, '存储故障'),
        ] as $fault) {
            $this->assertUnrecognized($this->interrupt($fault));
        }
    }

    private function assertUnrecognized(Throwable $error): void
    {
        try {
            $this->retry($error, static fn() => self::fail('禁止重连'));
            self::fail();
        } catch (Throwable $actual) {
            self::assertSame($error, $actual);
        }
    }

    #[TestWith([false, 0])]
    #[TestWith([true, 0])]
    #[TestWith([false, 1317])]
    #[TestWith([true, 1053])]
    #[TestWith([false, SOCKET_ECONNRESET])]
    public function testUserNetworkErrorsAreNotSourceFailures(bool $missing, int $code): void
    {
        $fault = match ($code) {
            0 => new TimeoutException('MySQL replication timed out'),
            SOCKET_ECONNRESET => new MySqlException('MySQL TLS handshake failed: Connection reset by peer', $code),
            default => new MySqlException('shutdown', $code),
        };
        $throw = static fn() => throw $fault;
        $input = [$this->query($missing ? "XA ROLLBACK X'61',X'',1" : 'CREATE TABLE t (id INT)')];
        try {
            $this->session->subscribe($this->initial, $this->retry->watch($input), $this->store,
                new SubscriptionOptions($throw, $throw));
            self::fail();
        } catch (MySqlException $error) {
            self::assertSame($fault, $error);
            $this->assertUnrecognized($error);
        }
        self::assertSame([], $this->writes());
    }

    public function testBrokenTransactionIsRebuiltFromCheckpoint(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $start = $this->store->load();
        $events = [$this->query('BEGIN'), ...$this->insert('t', 1), $this->query('COMMIT')];
        $stream = (static function () use ($events) {
            yield from array_slice($events, 0, 3);
            throw new TimeoutException('read');
        })();
        try {
            (new SubscriptionSession())->subscribe($start, $this->retry->watch($stream), $this->store,
                new SubscriptionOptions(static fn() => self::fail('半笔事务不能交付')));
            self::fail();
        } catch (TimeoutException $error) {
            self::assertTrue($this->retry($error, static fn() => true));
        }
        self::assertSame([$start->position], $this->writes());
        $rows = [];
        (new SubscriptionSession())->subscribe($this->store->load(), $this->retry->watch($events), $this->store,
            new SubscriptionOptions(static function ($tx) use (&$rows): void {
                $rows[] = $tx->getEvents()[0]->getAfter();
            }));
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
                $cdc->setOnTransaction(static fn() => self::fail())
                    ->setOnDisconnect(function (DisconnectEvent $event) use (&$calls, $cdc): bool {
                        self::assertSame(1, ++$calls);
                        self::assertSame($cdc->getConfig()->address(), $event->getAddress());
                        self::assertSame(DisconnectPhase::CONNECT, $event->getPhase());
                        self::assertInstanceOf(BootstrapException::class, $event->getException());
                        // 模拟源端不可达期间，本地持久化状态丢失。
                        $this->store->clear();
                        $this->store->close();
                        return true;
                    })->subscribe();
                self::fail();
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::NOT_FOUND, $error->reason);
            }
            self::assertSame(1, $calls);
        });
    }

    public function testConnectionAndHeartbeatState(): void
    {
        TransportFailure::connect($this->transport, function (): void {
            self::assertSame(SubscriptionStatus::CONNECTING, $this->monitor->snapshot()->getStatus());
        });
        self::assertSame(SubscriptionStatus::INITIALIZING, $this->monitor->snapshot()->getStatus());
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $format = (new EventDecoder(Checksum::CRC32))->decode(hex2bin($lines[13]));
        iterator_to_array($this->retry->watch([$format, self::event(EventType::HEARTBEAT, 'log.1', 157)]));
        $state = $this->monitor->snapshot();
        self::assertSame(SubscriptionStatus::SUBSCRIBING, $state->getStatus());
        self::assertNotNull($state->getLastHeartbeatTime());
        self::assertNull($state->getLastEventTime());
        self::assertNull($state->getLastTransactionTime());
        self::assertSame(0, $state->getPendingTransactionCount());
    }

    public function testExternalStopDuringBackoff(): void
    {
        $this->offline(static function (MysqlCdc $cdc): void {
            $idle = $cdc->getState();
            self::assertSame(SubscriptionStatus::IDLE, $idle->getStatus());
            self::assertNull($idle->getDurablePosition());
            $calls = 0;
            $cdc->setOnTransaction(static fn() => self::fail())
                ->setOnDisconnect(static function () use ($cdc, &$calls): bool {
                    self::assertSame(SubscriptionStatus::RECONNECTING, $cdc->getState()->getStatus());
                    self::assertSame(1, $cdc->getState()->getReconnectAttempts());
                    self::assertSame(1, ++$calls);
                    Timer::after(2, $cdc->stop(...));
                    Coroutine::sleep(0.02);
                    self::assertSame(SubscriptionStatus::STOPPING, $cdc->getState()->getStatus());
                    return true;
                })->subscribe();
            self::assertSame(1, $calls);
            self::assertEquals($idle, $cdc->getState());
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
                    'subscribe' => $cdc->setOnTransaction(static fn() => self::fail())->subscribe(),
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
