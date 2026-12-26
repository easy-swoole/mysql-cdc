<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\ReconnectAction;
use EasySwoole\MysqlCdc\SourceChangedEvent;
use EasySwoole\MysqlCdc\SourceChangeType;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\SubscriptionStatus;
use EasySwoole\MysqlCdc\Tests\Support\ReplicaTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Exception\TimeoutException;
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

    private function candidateGroup(int $position = 900, int $gno = 2, ?int $commitUs = null): array
    {
        $this->position = $position;
        $gtid = "\0" . str_repeat("\xaa", 16) . pack('P', $gno);
        if ($commitUs !== null) {
            $gtid .= pack('CPP', 2, 0, $gno) . substr(pack('P', $commitUs), 0, 7);
        }
        return [$this->nextEvent(EventType::GTID, $gtid),
            $this->query('BEGIN'), ...$this->insert('t', 40 + $gno), $this->query('COMMIT')];
    }

    private static function candidateStream(Checkpoint $old, string $uuid, array $events, ?string $fault = null): array
    {
        $command = ReplicationConnection::gtidCommand(GtidSet::parse($old->gtidSet), 1234);
        return [['uuid' => $uuid, 'executed' => self::SID . ':1-3'],
            [4, 1234, $events, $fault, 'uuid' => $uuid, 'command' => $command]];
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
        $script = self::candidateStream($old, 'b', $events);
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
                self::assertSame(count($faults), $state->getSourceChangeCount(SourceChangeType::ACTIVE));
                self::assertSame(0, $state->getSourceChangeCount(SourceChangeType::DURABLE));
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

    /** S401、S402。第二笔回调尚未返回时检查首组进度。批量模式下让 B 断线，再从 A 的集合重放。 */
    #[TestWith([1])]
    #[TestWith([100])]
    public function testFirstGroupProgressAndConfirmation(int $batch): void
    {
        $old = $this->checkpointAtA();
        $commitUs = 1_700_000_000_123_456;
        $first = $this->candidateGroup(commitUs: $commitUs);
        $end = $this->position;
        $script = self::candidateStream($old, 'b', [...$first, ...$this->candidateGroup($end, 3)]);
        if ($batch > 1) {
            array_push($script, ...self::candidateStream($old, 'b', $first));
        }
        $this->withSource($script, function (Config $config) use ($old, $batch, $commitUs, $end): void {
            $config->setStandby([$config->address()]);
            $config->setPort(1);
            $config->setGtidMode(true);
            $config->setCheckpointBatchSize($batch);
            $config->setCheckpointInterval(60000);
            $cdc = new MysqlCdc($config);
            $durable = null;
            $rows = $states = [];
            $cdc->setOnDisconnect(static function (DisconnectEvent $event) use ($cdc, $old): ReconnectAction {
                self::assertSame(1, $event->getAttempts());
                self::assertEquals($old, $cdc->getCheckpoint());
                if ($event->getPhase() === DisconnectPhase::CONNECT) {
                    return ReconnectAction::NEXT;
                }
                self::assertInstanceOf(ReplicationEndedException::class, $event->getException());
                self::assertSame(1, $cdc->getState()->getReconnectCount());
                return ReconnectAction::RETRY;
            })->setOnSourceChanged(static function (SourceChangedEvent $event) use ($cdc, &$durable): void {
                if ($event->getType() === SourceChangeType::DURABLE) {
                    self::assertNull($durable);
                    $durable = $cdc->getState();
                }
            })->setOnTransaction(static function (Transaction $tx) use ($cdc, $batch, &$rows, &$states): void {
                $rows[] = $tx->getEvents()[0]->getAfter()['id'];
                $states[] = $cdc->getState();
                if (count($rows) === ($batch === 1 ? 2 : 3)) {
                    $cdc->stop();
                }
            })->subscribe();
            self::assertSame($batch === 1 ? [42, 43] : [42, 43, 42], $rows);
            self::assertSame(self::SID . ($batch === 1 ? ':1-3' : ':1-2'), $cdc->getCheckpoint()->gtidSet);
            self::assertSame(1, $states[0]->getReconnectAttempts());
            self::assertNotNull($durable);
            // 逐笔确认时，通知入口与下一笔回调看到同一次采样，不依赖休眠或时钟精度。
            if ($batch === 1) {
                self::assertSame($durable->getLastTransactionLag(), $states[1]->getLastTransactionLag());
            }
            $state = $batch === 1 ? $durable : $states[1];
            self::assertSame(1, $state->getProcessedTransactions());
            self::assertSame(1, $state->getDeliveredTransactions());
            self::assertSame(1, $state->getDeliveredRows());
            self::assertSame(0, $state->getReconnectAttempts());
            self::assertSame($commitUs, $state->getLastCommitTimestamp());
            self::assertNotNull($state->getLastTransactionLag());
            self::assertSame($batch === 1 ? 0 : 1, $state->getPendingTransactionCount());
            self::assertSame($end, $state->getProcessedPosition()->position);
            self::assertSame($batch === 1 ? $end : $old->position, $state->getDurablePosition()->position);
            self::assertSame('b', $state->getActiveSource()->serverUuid);
            self::assertSame($batch === 1 ? 'b' : 'a', $state->getDurableSource()->serverUuid);
            self::assertSame(1, $state->getSourceChangeCount(SourceChangeType::ACTIVE));
            self::assertSame((int) ($batch === 1), $state->getSourceChangeCount(SourceChangeType::DURABLE));
        });
    }

    /** S389、S394。同一地址先接入 B，重连 B 后切至 C。订阅中清除注册只影响下次订阅。 */
    public function testSourceNotificationsAreFixedAcrossReconnects(): void
    {
        $old = $this->checkpointAtA();
        $group = $this->candidateGroup();
        $script = [
            ...self::candidateStream($old, 'b', $group),
            ...self::candidateStream($old, 'b', [self::event(EventType::HEARTBEAT, self::FILE, 157)]),
            ...self::candidateStream($old, 'c', $group),
        ];
        $this->withSource($script, function (Config $config): void {
            $config->setGtidMode(true);
            $config->setCheckpointBatchSize(2);
            $config->setCheckpointInterval(60000);
            $cdc = new MysqlCdc($config);
            $seen = $changes = [];
            $cdc->setOnSourceChanged(static fn() => self::fail('旧注册已覆盖'))
                ->setOnSourceChanged(static function (SourceChangedEvent $event) use ($cdc, &$changes): bool {
                    $state = $cdc->getState();
                    $changes[] = [$event->getType(), $event->getPrevious()->serverUuid, $event->getCurrent()->serverUuid,
                        $state->getSourceChangeCount(SourceChangeType::ACTIVE),
                        $state->getSourceChangeCount(SourceChangeType::DURABLE)];
                    self::assertSame($cdc, $cdc->setOnSourceChanged(null));
                    return false;
                })->setOnDisconnect(static function (DisconnectEvent $event) use ($cdc): bool {
                    self::assertInstanceOf(ReplicationEndedException::class, $event->getException());
                    self::assertSame('a', $cdc->getCheckpoint()->serverUuid);
                    return $cdc->getState()->getReconnectCount() < 2;
                })->setOnTransaction(static function (Transaction $tx) use ($cdc, &$seen): void {
                    $seen[] = $tx->getServerUuid();
                    if ($tx->getServerUuid() === 'c') {
                        $cdc->stop();
                    }
                })->subscribe();
            self::assertSame(['b', 'c'], $seen);
            self::assertSame([
                [SourceChangeType::ACTIVE, 'a', 'b', 1, 0],
                [SourceChangeType::ACTIVE, 'b', 'c', 2, 0],
                [SourceChangeType::DURABLE, 'a', 'c', 2, 1],
            ], $changes);
            self::assertSame('c', $cdc->getCheckpoint()->serverUuid);
        });
    }

    /** S391。身份检查通过但复制请求被拒绝，尚未收到有效事件。 */
    public function testRejectedDumpDoesNotActivateCandidate(): void
    {
        $old = $this->checkpointAtA();
        $this->withSource(self::candidateStream($old, 'b', [], 'purge'), function (Config $config) use ($old): void {
            $config->setGtidMode(true);
            $cdc = new MysqlCdc($config);
            try {
                $cdc->setOnTransaction(static fn() => self::fail())
                    ->setOnSourceChanged(static fn() => self::fail('首次响应为错误时不能通知换源'))
                    ->subscribe();
                self::fail('复制请求应被拒绝');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::BINLOG_PURGED, $error->reason);
            }
            self::assertEquals($old, $cdc->getCheckpoint());
        });
    }

    /** S391、S392。ACTIVE 后故意放置损坏的格式描述，停止或抛错时都不能读到第二包。 */
    #[TestWith([SourceChangeType::ACTIVE, false])]
    #[TestWith([SourceChangeType::ACTIVE, true])]
    #[TestWith([SourceChangeType::DURABLE, false])]
    #[TestWith([SourceChangeType::DURABLE, true])]
    public function testStopOrThrowInSourceNotification(SourceChangeType $type, bool $throws): void
    {
        $old = $this->checkpointAtA();
        $first = $this->candidateGroup();
        $after = $this->position;
        $second = $this->candidateGroup($after, 3);
        $active = $type === SourceChangeType::ACTIVE;
        $script = self::candidateStream($old, 'b', [...$first, ...$second], $active ? 'crc' : null);
        if ($active) {
            array_push($script, ...self::candidateStream($old, 'b', $first));
        } else {
            $script[] = ['sameSource' => true, 'uuid' => 'b'];
            $script[] = [$after, 1234, $second, 'uuid' => 'b'];
        }
        $this->withSource($script, function (Config $config) use ($old, $after, $type, $active, $throws): void {
            $config->setGtidMode(true);
            $cdc = new MysqlCdc($config);
            $fault = $throws ? new TimeoutException('通知处理器超时') : null;
            $rows = $types = [];
            $cdc->setOnDisconnect(static fn() => self::fail('通知异常不得进入断线决策'))
                ->setOnTransaction(static function (Transaction $tx) use ($cdc, &$rows): void {
                    $rows[] = $id = $tx->getEvents()[0]->getAfter()['id'];
                    if ($id === 43) {
                        $cdc->stop();
                    }
                })->setOnSourceChanged(static function (SourceChangedEvent $event) use (
                    $cdc, $type, $old, $after, $fault, &$types,
                ): void {
                    $types[] = $event->getType();
                    $state = $cdc->getState();
                    self::assertEquals(SourceInfo::fromAddress($old->sourceAddress, 'a'), $event->getPrevious());
                    self::assertEquals(SourceInfo::fromAddress($cdc->getConfig()->address(), 'b'), $event->getCurrent());
                    self::assertEquals($event->getCurrent(), $state->getActiveSource());
                    self::assertSame(1, $state->getSourceChangeCount(SourceChangeType::ACTIVE));
                    $committed = $event->getType() === SourceChangeType::DURABLE;
                    self::assertSame((int) $committed, $state->getSourceChangeCount(SourceChangeType::DURABLE));
                    self::assertSame($committed ? $after : $old->position, $cdc->getCheckpoint()->position);
                    self::assertSame($committed ? 'b' : 'a', $state->getDurableSource()->serverUuid);
                    if ($event->getType() === $type) {
                        if ($fault) {
                            throw $fault;
                        }
                        $cdc->stop();
                    }
                });
            try {
                $cdc->subscribe();
                self::assertNull($fault);
            } catch (TimeoutException $error) {
                self::assertSame($fault, $error);
            }
            self::assertSame(SubscriptionStatus::IDLE, $cdc->getState()->getStatus());
            if ($active) {
                self::assertSame([SourceChangeType::ACTIVE], $types);
                self::assertSame([], $rows);
                self::assertEquals($old, $cdc->getCheckpoint());
                $cdc->setOnSourceChanged(null)->setOnTransaction(static function () use ($cdc): void {
                    self::assertSame(1, $cdc->getState()->getSourceChangeCount(SourceChangeType::ACTIVE));
                    $cdc->stop();
                })->subscribe();
                self::assertSame('b', $cdc->getCheckpoint()->serverUuid);
                return;
            }
            self::assertSame([42], $rows);
            self::assertSame($after, $cdc->getCheckpoint()->position);
            $cdc->subscribe();
            self::assertSame([42, 43], $rows);
            self::assertSame([SourceChangeType::ACTIVE, SourceChangeType::DURABLE], $types);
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
                                    self::assertSame(0, $state->getSourceChangeCount(SourceChangeType::ACTIVE));
                                    self::assertSame(0, $state->getSourceChangeCount(SourceChangeType::DURABLE));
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
