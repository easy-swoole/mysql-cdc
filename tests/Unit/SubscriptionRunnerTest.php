<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\ReconnectAction;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\SubscriptionStatus;
use EasySwoole\MysqlCdc\Tests\Support\ReplicaTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;
use Swoole\Coroutine;
use Swoole\Coroutine\Socket;
use Swoole\Timer;
use Throwable;

final class SubscriptionRunnerTest extends ReplicaTestCase
{
    private const SID = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';

    /** S363。只监听不发握手包，停止后等待建连超时，覆盖未设置断线回调的真实入口。 */
    public function testStopDuringHandshakeWithoutDisconnectCallback(): void
    {
        $this->withSource([], function (Config $config): void {
            $config->setMaxConnectTime(0.1);
            $cdc = new MysqlCdc($config);
            $connecting = null;
            Timer::after(2, static function () use ($cdc, &$connecting): void {
                $connecting = $cdc->getState();
                $cdc->stop();
            });
            $cdc->setOnTransaction(static fn() => self::fail())->subscribe();
            self::assertSame(SubscriptionStatus::CONNECTING, $connecting->getStatus());
            $address = $connecting->getConnectingAddress();
            self::assertSame($config->address(), $address);
            $address['port'] = 0;
            self::assertSame($config->address(), $connecting->getConnectingAddress());
            self::assertNull($connecting->getActiveSource());
            self::assertNull($connecting->getDurableSource());
            self::assertNull($cdc->getState()->getConnectingAddress());
            self::assertSame(self::START, $cdc->getCheckpoint()->position);
        });
    }

    private function checkpointAtA(): Checkpoint
    {
        $base = $this->store->load();
        $old = new Checkpoint('a', self::DATABASE, self::FILE, self::START, $base->tables, $base->schemaMetadata,
            0, gtidSet: self::SID . ':1', sourceAddress: ['host' => '127.0.0.1', 'port' => 1]);
        $this->store->initialize($old, true);
        $this->store->close();
        return $old;
    }

    private function candidateGroup(): array
    {
        $this->position = 900;
        return [$this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', 2)),
            $this->query('BEGIN'), ...$this->insert('t', 42), $this->query('COMMIT')];
    }

    /** S377。事件只暴露故障当次的地址，调用方修改返回数组不影响事件。 */
    private static function assertAddress(array $expected, DisconnectEvent $event): void
    {
        $address = $event->getAddress();
        self::assertSame($expected, $address);
        $address['host'] = 'changed';
        $address['port'] = 0;
        self::assertSame($expected, $event->getAddress());
    }

    /** S376。A 拒绝连接，B 落后，自动检查 C 后只重试 C。 */
    public function testDisconnectAddressAfterSkippingLaggingCandidate(): void
    {
        $old = $this->checkpointAtA();
        $this->withSource([['uuid' => 'b', 'executed' => '']], function (Config $config) use ($old): void {
            // C 绑定本机端口但不监听，确保两次连接都会被拒绝。
            $blocked = new Socket(AF_INET, SOCK_STREAM, 0);
            try {
                self::assertTrue($blocked->bind('127.0.0.1', 0));
                $c = ['host' => '127.0.0.1', 'port' => $blocked->getsockname()['port']];
                $config->setStandby([$config->address(), $c]);
                $config->setPort(1);
                $config->setGtidMode(true);
                $events = [];
                $cdc = new MysqlCdc($config);
                $cdc->setOnTransaction(static fn() => self::fail())
                    ->setOnDisconnect(static function (DisconnectEvent $event) use (&$events): ReconnectAction {
                        $events[] = $event;
                        self::assertSame(count($events), $event->getAttempts());
                        self::assertSame(DisconnectPhase::CONNECT, $event->getPhase());
                        return match (count($events)) {
                            1 => ReconnectAction::NEXT,
                            2 => ReconnectAction::RETRY,
                            default => ReconnectAction::STOP,
                        };
                    });
                try {
                    $cdc->subscribe();
                    self::fail('停止重连应抛出最后一次建连异常');
                } catch (BootstrapException $error) {
                    self::assertCount(3, $events);
                    self::assertSame($error, $events[2]->getException());
                }
                self::assertAddress($old->sourceAddress, $events[0]);
                self::assertAddress($c, $events[1]);
                self::assertAddress($c, $events[2]);
                self::assertSame($old->sourceAddress, $config->address());
                self::assertEquals($old, $cdc->getCheckpoint());
            } finally {
                $blocked->close();
            }
        });
    }

    /** S375、S377。B 只有心跳或首笔尚未确认时断线，故障地址是 B，正式断点仍在 A。 */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testDisconnectBeforeCandidateConfirmation(bool $delivered): void
    {
        $old = $this->checkpointAtA();
        $events = $delivered ? $this->candidateGroup() : [self::event(EventType::HEARTBEAT, self::FILE, 157)];
        $command = ReplicationConnection::gtidCommand(GtidSet::parse($old->gtidSet), 1234);
        $script = [['uuid' => 'b', 'executed' => self::SID . ':1-2'], [4, 1234, $events, 'uuid' => 'b', 'command' => $command]];
        $this->withSource($script, function (Config $config) use ($old, $delivered): void {
            $b = $config->address();
            $config->setStandby([$b]);
            $config->setPort(1);
            $config->setGtidMode(true);
            $config->setCheckpointBatchSize(3);
            $config->setCheckpointInterval(60000);
            $cdc = new MysqlCdc($config);
            $faults = [];
            $rows = [];
            $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, $b, &$rows): void {
                $active = $cdc->getState()->getActiveSource();
                self::assertSame($b + ['serverUuid' => 'b'], get_object_vars($active));
                $rows[] = $tx->getEvents()[0]->getAfter()['id'];
            })->setOnDisconnect(static function (DisconnectEvent $event) use ($cdc, $old, &$faults): ReconnectAction {
                $state = $cdc->getState();
                self::assertNull($state->getActiveSource());
                self::assertNull($state->getConnectingAddress());
                self::assertEquals(SourceInfo::fromAddress($old->sourceAddress, 'a'), $state->getDurableSource());
                self::assertSame(0, $state->getSourceChangeCount());
                $faults[] = $event;
                return count($faults) === 1 ? ReconnectAction::NEXT : ReconnectAction::STOP;
            });
            try {
                $cdc->subscribe();
                self::fail('复制流 EOF 应传递给调用方');
            } catch (ReplicationEndedException $error) {
                self::assertCount(2, $faults);
                self::assertSame($error, $faults[1]->getException());
            }
            self::assertAddress($old->sourceAddress, $faults[0]);
            self::assertAddress($b, $faults[1]);
            self::assertSame($delivered ? DisconnectPhase::SUBSCRIBE : DisconnectPhase::INITIALIZE, $faults[1]->getPhase());
            self::assertSame($delivered ? 1 : 2, $faults[1]->getAttempts());
            self::assertSame($delivered ? [42] : [], $rows);
            self::assertEquals($old, $cdc->getCheckpoint());
        });
    }

    /** A 拒绝连接，B 检查期间允许另一个协程停止订阅，C 只在授权且未停止时拉流。 */
    #[TestWith([true, true])]
    #[TestWith([true, false])]
    #[TestWith([false, true])]
    #[TestWith([false, true, '8.0.25'])]
    #[TestWith([false, true, '8.0.26'])]
    public function testCandidateSelection(bool $stop, bool $lagging, string $version = '8.4.0'): void
    {
        $old = $this->checkpointAtA();
        $d = $old->gtidSet;
        $cdc = null;
        $b = ['uuid' => 'b', 'executed' => $lagging ? '' : $d, 'duringCheck' => static function () use (&$cdc, $stop): void {
            $state = $cdc->getState();
            self::assertSame($cdc->getConfig()->getStandby()[0], $state->getConnectingAddress());
            self::assertNull($state->getActiveSource());
            self::assertSame('a', $state->getDurableSource()->serverUuid);
            if ($stop) {
                $cdc->stop();
            }
        }];
        $this->withSource([$b], function (Config $config) use ($stop, $old, $d, &$cdc, $version): void {
            $listener = new Socket(AF_INET, SOCK_STREAM, 0);
            try {
                self::assertTrue($listener->bind('127.0.0.1', 0));
                self::assertTrue($listener->listen());
                $address = ['host' => '127.0.0.1', 'port' => $listener->getsockname()['port']];
                $config->setStandby([$config->address(), $address]);
                $config->setPort(1);
                $config->setGtidMode(true);
                $cdc = new MysqlCdc($config);
                $failure = null;
                if (!$stop) {
                    $events = $this->candidateGroup();
                    $command = ReplicationConnection::gtidCommand(GtidSet::parse($d), 1234);
                    Coroutine::create(function () use ($listener, $events, $command, &$failure, $version, $cdc, $address): void {
                        try {
                            foreach ([['uuid' => 'c', 'executed' => self::SID . ':1-2'],
                                [4, 1234, $events, 'uuid' => 'c', 'command' => $command]] as $stream) {
                                $socket = $listener->accept(2);
                                self::assertInstanceOf(Socket::class, $socket);
                                try {
                                    $state = $cdc->getState();
                                    self::assertSame($address, $state->getConnectingAddress());
                                    self::assertNull($state->getActiveSource());
                                    self::assertSame('a', $state->getDurableSource()->serverUuid);
                                    self::assertSame(0, $state->getSourceChangeCount());
                                    $this->respond($socket, $stream + ['version' => $version]);
                                } finally {
                                    $socket->close();
                                }
                            }
                        } catch (Throwable $error) {
                            $failure = $error;
                        }
                    });
                }
                $attempts = 0;
                $rows = [];
                $cdc->setOnDisconnect(static function () use (&$attempts): ReconnectAction {
                    self::assertSame(1, ++$attempts);
                    return ReconnectAction::NEXT;
                })->setOnTransaction(static function (Transaction $tx) use ($cdc, &$rows): void {
                    $rows[] = $tx->getEvents()[0]->getAfter()['id'];
                    $cdc->stop();
                })->subscribe();
                if ($failure) {
                    throw $failure;
                }
                self::assertSame(1, $config->getPort());
                self::assertSame(1, $attempts);
                if ($stop) {
                    self::assertSame([], $rows);
                    self::assertEquals($old, $cdc->getCheckpoint());
                    self::assertFalse($listener->accept(0.02));
                } else {
                    self::assertSame([42], $rows);
                    self::assertSame('c', $cdc->getCheckpoint()->serverUuid);
                    self::assertSame($address, $cdc->getCheckpoint()->sourceAddress);
                    self::assertSame(self::SID . ':1-2', $cdc->getCheckpoint()->gtidSet);
                }
            } finally {
                $listener->close();
            }
        });
    }
}
