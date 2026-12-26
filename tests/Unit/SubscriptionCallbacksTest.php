<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\ReconnectAction;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\SubscriptionStatus;
use EasySwoole\MysqlCdc\Tests\Support\ReplicaTestCase;
use EasySwoole\MysqlCdc\Transaction;
use LogicException;
use RuntimeException;

final class SubscriptionCallbacksTest extends ReplicaTestCase
{
    private function row(int $id, string $end = 'COMMIT'): array
    {
        return [$this->query('BEGIN'), ...$this->insert('t', $id), $this->query($end)];
    }

    /** S192、S193。注册不取锁，缺少事务回调时即使没有可用路径也不访问存储。 */
    public function testRequiredCallbackAndSerialDelivery(): void
    {
        $events = [...$this->row(1), ...$this->row(2, 'ROLLBACK')];
        $this->withSource([null, [self::START, 1234, $events]], function (Config $config): void {
            $cdc = new MysqlCdc($config);
            $fail = static fn() => self::fail();
            self::assertSame($cdc, $cdc->setOnMissingXa($fail)->setOnDisconnect($fail)->setOnSourceChanged($fail));
            foreach ([$cdc, new MysqlCdc(new Config())] as $instance) {
                try {
                    $instance->subscribe(StartupMode::RESUME);
                    self::fail();
                } catch (LogicException $error) {
                    self::assertStringContainsString('setOnTransaction', $error->getMessage());
                }
                self::assertSame(SubscriptionStatus::IDLE, $instance->getState()->getStatus());
            }
            self::assertFileDoesNotExist($this->store->path . '.lock');
            $seen = [];
            self::assertSame($cdc, $cdc->setOnTransaction($fail));
            $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$seen): bool {
                $seen[] = $tx->isCommitted();
                if ($tx->isRolledBack()) {
                    $cdc->stop();
                }
                return false;
            })->subscribe();
            self::assertSame([true, false], $seen);
            self::assertSame($this->position, $cdc->getCheckpoint()->position);
        });
    }

    /** S194。可选决策和通知均可清除，不能泄漏到另一个实例。 */
    public function testClearOptionalDecisions(): void
    {
        $xa = $this->query("XA COMMIT X'61',X'',1");
        $this->withSource([null, [self::START, 1234, [$xa]], null, [self::START, 1234, []]],
            static function (Config $config): void {
                $cdc = new MysqlCdc($config);
                $fail = static fn() => self::fail();
                $cdc->setOnTransaction($fail)->setOnMissingXa($fail)->setOnDisconnect($fail)
                    ->setOnSourceChanged($fail)->setOnMissingXa(null)->setOnDisconnect(null)->setOnSourceChanged(null);
                try {
                    $cdc->subscribe();
                    self::fail();
                } catch (CheckpointException $error) {
                    self::assertSame(CheckpointError::XA_NOT_FOUND, $error->reason);
                }
                try {
                    $cdc->subscribe();
                    self::fail();
                } catch (ReplicationEndedException) {
                    self::assertSame(self::START, $cdc->getCheckpoint()->position);
                }
                try {
                    (new MysqlCdc($config))->subscribe();
                    self::fail();
                } catch (LogicException $error) {
                    self::assertStringContainsString('setOnTransaction', $error->getMessage());
                }
            });
    }

    /** S195。自动重连沿用 A，显式重新订阅才使用 B。 */
    public function testCallbacksAreFixedForAllAttempts(): void
    {
        $one = $this->row(1);
        $afterOne = $this->position;
        $two = [$this->query("XA COMMIT X'61',X'',1"), ...$this->row(3)];
        $afterTwo = $this->position;
        $three = [$this->query("XA ROLLBACK X'62',X'',1"), ...$this->row(5)];
        $script = [null, [self::START, 1234, $one], null, [$afterOne, 1234, $two],
            null, [$afterTwo, 1234, []], null, [$afterTwo, 1234, $three]];
        $this->withSource($script, function (Config $config): void {
            $cdc = new MysqlCdc($config);
            $calls = [];
            $register = static function (string $name) use ($cdc, &$calls, &$register): void {
                $cdc->setOnDisconnect(static function (DisconnectEvent $e) use (&$calls, $name): ReconnectAction {
                    $calls[] = $name . ' retry ' . $e->getAttempts();
                    return ReconnectAction::RETRY;
                });
                $cdc->setOnMissingXa(static function () use (&$calls, $name): bool {
                    $calls[] = $name . ' missing';
                    return true;
                });
                $cdc->setOnTransaction(static function (Transaction $tx) use ($name, $register, $cdc, &$calls): void {
                    $id = $tx->getEvents()[0]->getAfter()['id'];
                    $calls[] = $name . $id;
                    if ($id === 1) {
                        $register('B');
                    } else {
                        $cdc->stop();
                    }
                });
            };
            $register('A');
            $cdc->subscribe();
            self::assertSame(['A1', 'A retry 1', 'A missing', 'A3'], $calls);
            $calls = [];
            $cdc->subscribe();
            self::assertSame(['B retry 1', 'B missing', 'B5'], $calls);
            self::assertSame($this->position, $cdc->getCheckpoint()->position);
        });
    }

    /** S196。业务抛错不重连，同一回调仍能重放未确认事务。 */
    public function testReuseAfterStopAndFailure(): void
    {
        $one = $this->row(1);
        $end = $this->position;
        $two = [$end, 1234, $this->row(2)];
        $this->withSource([null, [self::START, 1234, $one], null, $two, null, $two], function (Config $config) use ($end): void {
            $cdc = new MysqlCdc($config);
            $calls = [];
            $failure = new RuntimeException();
            $cdc->setOnDisconnect(static fn() => self::fail());
            $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$calls, $failure): void {
                $calls[] = $tx->getEvents()[0]->getAfter()['id'];
                if (count($calls) === 2) {
                    throw $failure;
                }
                $cdc->stop();
            });
            $cdc->subscribe(StartupMode::RESUME);
            try {
                $cdc->subscribe(StartupMode::RESUME);
                self::fail();
            } catch (RuntimeException $error) {
                self::assertSame($failure, $error);
            }
            self::assertSame($end, $cdc->getCheckpoint()->position);
            $cdc->subscribe();
            self::assertSame([1, 2, 2], $calls);
            self::assertSame($this->position, $cdc->getCheckpoint()->position);
        });
    }
}
