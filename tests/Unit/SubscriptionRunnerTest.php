<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\ReconnectAction;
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
            Timer::after(2, $cdc->stop(...));
            $cdc->setOnTransaction(static fn() => self::fail())->subscribe();
            self::assertSame(self::START, $cdc->getCheckpoint()->position);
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
        $base = $this->store->load();
        $d = self::SID . ':1';
        $old = new Checkpoint('a', self::DATABASE, self::FILE, self::START, $base->tables, $base->schemaMetadata,
            0, gtidSet: $d, sourceAddress: ['host' => '127.0.0.1', 'port' => 1]);
        $this->store->initialize($old, true);
        $this->store->close();
        $cdc = null;
        $b = ['uuid' => 'b', 'executed' => $lagging ? '' : $d, 'duringCheck' => static function () use (&$cdc, $stop): void {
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
                    $this->position = 900;
                    $events = [$this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', 2)),
                        $this->query('BEGIN'), ...$this->insert('t', 42), $this->query('COMMIT')];
                    $command = ReplicationConnection::gtidCommand(GtidSet::parse($d), 1234);
                    Coroutine::create(function () use ($listener, $events, $command, &$failure, $version): void {
                        try {
                            foreach ([['uuid' => 'c', 'executed' => self::SID . ':1-2'],
                                [4, 1234, $events, 'uuid' => 'c', 'command' => $command]] as $stream) {
                                $socket = $listener->accept(2);
                                self::assertInstanceOf(Socket::class, $socket);
                                try {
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
