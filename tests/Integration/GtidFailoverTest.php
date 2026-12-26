<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\ReconnectAction;
use EasySwoole\MysqlCdc\SourceChangedEvent;
use EasySwoole\MysqlCdc\SourceChangeType;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\SubscriptionState;
use EasySwoole\MysqlCdc\SubscriptionStatus;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Exception\TimeoutException;
use EasySwoole\Mysqli\Protocol\Connection;
use Swoole\Timer;

/** 两个本地隔离节点。副本须开启上游日志且没有额外业务历史。 */
final class GtidFailoverTest extends MySqlTestCase
{
    public function testBootstrapWithoutBackupAdmin(): void
    {
        $user = getenv('CDC_SUBSCRIBER_USER');
        if (!$user) {
            self::markTestSkipped('需要 CDC_SUBSCRIBER_USER 指向仅授予复制与读表权限的账号');
        }
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(59802);
        $this->config->setGtidMode(true);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-reader-'));
        try {
            $this->runInCoroutine(function () use ($user): void {
                $writer = new Connection(clone $this->config);
                $writer->connect();
                try {
                    $this->config->setUser($user);
                    $this->config->setPassword((string) getenv('CDC_SUBSCRIBER_PASSWORD'));
                    $this->config->setTimeout(2);
                    $cdc = new MysqlCdc($this->config);
                    $reject = static fn() => self::fail('首次建点与管理操作不能通知换源');
                    self::assertSame($cdc, $cdc->setOnSourceChanged($reject));
                    $executed = self::executed($writer);
                    self::assertSame($executed, $cdc->initialize()->gtidSet);
                    self::assertSame($executed, $cdc->reset()->gtidSet);
                    self::assertSame($executed, $cdc->syncSchema()->gtidSet);
                    $cdc->clear();
                    self::assertNull($cdc->getCheckpoint());
                    $state = self::idle($cdc);
                    $checkpoint = $cdc->getCheckpoint();
                    self::assertSame($executed, $checkpoint->gtidSet);
                    $source = new SourceInfo($this->config->getHost(), $this->config->getPort(), $checkpoint->serverUuid);
                    self::assertSources($state, $source, $source, 0, 0);
                    // S378、S386。首次 AUTO 在备用地址建点，重连一次，两类换源次数均为零。
                    $cdc->clear();
                    $offline = clone $this->config;
                    $offline->setPort(1);
                    $offline->setStandby([$this->config->address()]);
                    $reader = new MysqlCdc($offline);
                    $reader->setOnSourceChanged($reject);
                    $reader->setOnDisconnect(static function (DisconnectEvent $event) use ($reader, $offline): ReconnectAction {
                        self::assertSame($offline->address(), $event->getAddress());
                        self::assertSources($reader->getState(), null, null, 0, 0);
                        return ReconnectAction::NEXT;
                    });
                    $state = self::idle($reader);
                    self::assertSame(1, $state->getReconnectCount());
                    self::assertSources($state, $source, $source, 0, 0);
                    $checkpoint = $reader->getCheckpoint();
                    self::assertSame($this->config->address(), $checkpoint->sourceAddress);
                    $this->config->setGtidMode(false);
                    try {
                        (new MysqlCdc($this->config))->initialize();
                        self::fail('文件模式不能恢复 GTID 断点');
                    } catch (CheckpointException $e) {
                        self::assertSame(CheckpointError::GTID_MODE_CHANGED, $e->reason);
                    }
                    self::assertEquals($checkpoint, $cdc->getCheckpoint());
                } finally {
                    $writer->close();
                }
            });
        } finally {
            $this->removeCheckpoint();
        }
    }

    private static function assertSources(
        SubscriptionState $state, ?SourceInfo $active, ?SourceInfo $durable, int $activeChanges, int $durableChanges,
    ): void {
        self::assertNull($state->getConnectingAddress());
        self::assertEquals($active, $state->getActiveSource());
        self::assertEquals($durable, $state->getDurableSource());
        self::assertSame($durable?->serverUuid, $state->getDurablePosition()?->serverUuid);
        self::assertSame($activeChanges, $state->getSourceChangeCount(SourceChangeType::ACTIVE));
        self::assertSame($durableChanges, $state->getSourceChangeCount(SourceChangeType::DURABLE));
    }

    /** 单次切换的两个通知时点，各自的来源、计数和已提交位置必须一致。 */
    private static function assertChange(
        MysqlCdc $cdc, SourceChangedEvent $event, SourceInfo $from, SourceInfo $to,
    ): void {
        self::assertEquals($from, $event->getPrevious());
        self::assertEquals($to, $event->getCurrent());
        $state = $cdc->getState();
        $durable = $event->getType() === SourceChangeType::DURABLE;
        self::assertSources($state, $to, $durable ? $to : $from, 1, (int) $durable);
        self::assertEquals($cdc->getCheckpointPosition(), $state->getDurablePosition());
        self::assertSame(0, $state->getPendingTransactionCount());
    }

    private static function idle(MysqlCdc $cdc): SubscriptionState
    {
        $snapshot = null;
        $timer = Timer::tick(50, static function (int $id) use ($cdc, &$snapshot): void {
            $state = $cdc->getState();
            if ($state->getLastHeartbeatTime() !== null) {
                $snapshot = $state;
                Timer::clear($id);
                $cdc->stop();
            }
        });
        $timeout = Timer::after(10000, $cdc->stop(...));
        try {
            $cdc->setOnTransaction(static fn() => self::fail('空闲期间不应交付事务'))->subscribe();
            self::assertNotNull($snapshot, '未收到空闲心跳');
            self::assertSame(SubscriptionStatus::IDLE, $cdc->getState()->getStatus());
            self::assertSources($cdc->getState(), null, null, 0, 0);
            return $snapshot;
        } finally {
            foreach ([$timer, $timeout] as $id) {
                if (Timer::exists($id)) {
                    Timer::clear($id);
                }
            }
        }
    }

    public function testHandoffWithXidAndHistoricalColumns(): void
    {
        $port = (int) getenv('CDC_REPLICA_PORT');
        if (!$port) {
            self::markTestSkipped('需要 CDC_REPLICA_PORT 指向同源副本');
        }
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(59801);
        $this->config->setGtidMode(true);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-gtid-'));
        try {
            $this->runInCoroutine(function () use ($port): void {
                $sql = new Connection($this->config);
                $sql->connect();
                $config = clone $this->config;
                $config->setPort($port);
                $replica = new Connection($config);
                $replica->connect();
                $name = 'gtid_' . bin2hex(random_bytes(4));
                $pending = false;
                try {
                    $version = $sql->query('SELECT VERSION() AS v')[0]['v'];
                    if (version_compare($version, '8.4', '>=')) {
                        $sql->query("SET SESSION gtid_next='AUTOMATIC:blue'");
                    }
                    $sql->query("CREATE TABLE {$name}(id INT PRIMARY KEY, n INT) ENGINE=InnoDB");
                    $cdc = new MysqlCdc($this->config);
                    $base = $cdc->initialize();
                    self::assertSame(self::executed($sql), $base->gtidSet);
                    $sql->query("XA START '{$name}'");
                    $sql->query("INSERT INTO {$name} VALUES (1,10)");
                    $sql->query("XA END '{$name}'");
                    $sql->query("XA PREPARE '{$name}'");
                    $pending = true;
                    $sql->query("INSERT INTO {$name} VALUES (2,20)");
                    $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc): void {
                        self::assertSame(20, $tx->getEvents()[0]->getAfter()['n']);
                        $cdc->stop();
                    })->subscribe();
                    $old = $cdc->getCheckpoint();
                    self::assertCount(1, $cdc->getPendingXaTransactions());
                    self::assertSame(self::executed($sql), $old->gtidSet);
                    // D = E，候选已收到 PREPARE 和普通组，但没有新事务，心跳不发布候选地址。
                    $covered = $old->gtidSet;
                    self::assertSame(0, (int) $replica->query(
                        "SELECT WAIT_FOR_EXECUTED_GTID_SET('{$covered}', 10) AS done")[0]['done']);
                    self::assertSame($covered, self::executed($replica),
                        '空闲换源要求主备 GTID 集合相等，请检查副本是否有独立初始化或本地写入');
                    $config->setTimeout(2);
                    $idle = new MysqlCdc($config);
                    // S379、S387。仅收到心跳时已能识别 B，断点仍属于 A。
                    $a = new SourceInfo($this->config->getHost(), $this->config->getPort(), $old->serverUuid);
                    $replicaUuid = $replica->query('SELECT @@server_uuid AS uuid')[0]['uuid'];
                    $b = new SourceInfo($config->getHost(), $port, $replicaUuid);
                    $changes = [];
                    $idle->setOnSourceChanged(static function (SourceChangedEvent $event) use ($idle, $a, $b, &$changes): void {
                        self::assertChange($idle, $event, $a, $b);
                        $changes[] = $event->getType();
                    });
                    $waiting = self::idle($idle);
                    self::assertSame(SubscriptionStatus::INITIALIZING, $waiting->getStatus());
                    self::assertSources($waiting, $b, $a, 1, 0);
                    self::assertSame([SourceChangeType::ACTIVE], $changes);
                    self::assertEquals($old, $idle->getCheckpoint());
                    // S375。管理实例配置 B 为主、A 为备。空闲换源和回调中断后仍应从 A 恢复。
                    $onReplica = clone $config;
                    $onReplica->setStandby([$this->config->address()]);
                    $manager = new MysqlCdc($onReplica);
                    $reject = static fn() => self::fail('管理操作、只读迭代和同源订阅不应通知换源');
                    $manager->setOnSourceChanged($reject);
                    self::assertEquals($old, $manager->initialize());
                    $sql->query("XA COMMIT '{$name}'");
                    $pending = false;
                    $sql->query("ALTER TABLE {$name} RENAME COLUMN n TO amount");
                    $sql->query("INSERT INTO {$name} VALUES (3,30)");
                    $executed = self::executed($sql);
                    self::assertSame(0, (int) $replica->query(
                        "SELECT WAIT_FOR_EXECUTED_GTID_SET('{$executed}', 10) AS done")[0]['done']);
                    $failure = new \RuntimeException('模拟下游中断');
                    try {
                        $idle->setOnTransaction(static fn() => throw $failure)->subscribe();
                        self::fail('首次回调失败应中断订阅');
                    } catch (\RuntimeException $e) {
                        self::assertSame($failure, $e);
                    }
                    self::assertSame([SourceChangeType::ACTIVE, SourceChangeType::ACTIVE], $changes,
                        '再次订阅仍以 A 为基准，B 交付失败不能产生确认通知');
                    self::assertEquals($old, $idle->getCheckpoint());
                    self::assertCount(1, $idle->getPendingXaTransactions());
                    self::assertEquals($old, $manager->initialize(StartupMode::RESUME));
                    // 原地址已移出配置。先连一个不监听的本地端口，再由 NEXT 选择副本。
                    $switch = clone $config;
                    $switch->setPort(1);
                    $switch->setStandby([$config->address()]);
                    $reader = new MysqlCdc($switch);
                    $attempts = [];
                    $reader->setOnDisconnect(static function (DisconnectEvent $event) use ($reader, $a, &$attempts): ReconnectAction {
                        self::assertSame($reader->getConfig()->address(), $event->getAddress());
                        self::assertSources($reader->getState(), null, $a, 0, 0);
                        $attempts[] = $event->getAttempts();
                        return ReconnectAction::NEXT;
                    });
                    $rows = $states = $order = [];
                    $confirmed = null;
                    $reader->setOnSourceChanged(static function (SourceChangedEvent $event) use (
                        $reader, $a, $b, &$order, &$confirmed,
                    ): bool {
                        self::assertChange($reader, $event, $a, $b);
                        $order[] = $event->getType();
                        if ($event->getType() === SourceChangeType::DURABLE) {
                            $confirmed = $reader->getState();
                        }
                        return false;
                    });
                    $timer = Timer::after(10000, $reader->stop(...));
                    try {
                        $reader->setOnTransaction(static function (Transaction $tx) use (
                            $reader, &$rows, &$states, &$order, $old,
                        ): void {
                            $order[] = $tx->isXa() ? 'xa' : ($tx->isDdl() ? 'ddl' : 'dml');
                            $states[] = $reader->getState();
                            if (!$rows) {
                                self::assertEquals($old, $reader->getCheckpoint());
                                self::assertEquals(BinlogPosition::from($old), $reader->getCheckpointPosition());
                                self::assertNotNull($tx->getPrepareGtid());
                            }
                            $rows[] = $tx->isDdl() ? 'ddl' : $tx->getEvents()[0]->getAfter();
                            if (count($rows) === 3) {
                                $reader->stop();
                            }
                        })->subscribe(StartupMode::RESUME);
                    } finally {
                        if (Timer::exists($timer)) {
                            Timer::clear($timer);
                        }
                    }
                    self::assertSame([['id' => 1, 'n' => 10], 'ddl', ['id' => 3, 'amount' => 30]], $rows);
                    self::assertSame([SourceChangeType::ACTIVE, 'xa', SourceChangeType::DURABLE, 'ddl', 'dml'], $order);
                    // S401。首组为 XA 终态，确认通知前已完成统计并清除连续失败，下一笔不能重复采样。
                    self::assertNotNull($confirmed);
                    self::assertSame(1, $states[0]->getReconnectAttempts());
                    self::assertSame(0, $confirmed->getReconnectAttempts());
                    self::assertSame(1, $confirmed->getProcessedTransactions());
                    self::assertSame(1, $confirmed->getDeliveredTransactions());
                    self::assertSame(1, $confirmed->getDeliveredRows());
                    self::assertEquals($confirmed->getProcessedPosition(), $confirmed->getDurablePosition());
                    self::assertNotNull($confirmed->getLastTransactionTime());
                    self::assertSame($confirmed->getLastTransactionLag(), $states[1]->getLastTransactionLag());
                    // 首笔 XA 终态确认后才切换。退出后重读三份历史快照，DDL 再次提交不能重复计次。
                    self::assertSources($states[0], $b, $a, 1, 0);
                    self::assertSources($states[1], $b, $b, 1, 1);
                    self::assertSources($states[2], $b, $b, 1, 1);
                    self::assertSame(SubscriptionStatus::IDLE, $reader->getState()->getStatus());
                    self::assertSources($reader->getState(), null, null, 0, 0);
                    $reader->setOnSourceChanged($reject);
                    self::assertSame([1], $attempts);
                    self::assertSame(1, $switch->getPort());
                    $next = $reader->getCheckpoint();
                    self::assertNotSame($old->serverUuid, $next->serverUuid);
                    self::assertEquals(BinlogPosition::from($next), $reader->getCheckpointPosition());
                    self::assertSame($config->address(), $next->sourceAddress);
                    self::assertSame($executed, $next->gtidSet);
                    self::assertSame([], $reader->getPendingXaTransactions());
                    self::assertEquals($next, (new MysqlCdc($config))->initialize(StartupMode::RESUME));
                    // S370。主地址仍不可达，原实例和重建后的实例均须按断点选择 B。
                    self::assertEquals($next, $reader->initialize());
                    self::assertEquals($next, (new MysqlCdc($switch))->initialize(StartupMode::RESUME));
                    // A 也可达时，必须优先采用已确认的 B。
                    $onPrimary = clone $this->config;
                    $onPrimary->setStandby([$config->address()]);
                    $original = new MysqlCdc($onPrimary);
                    $original->setOnSourceChanged($reject);
                    self::assertEquals($next, $original->initialize());
                    $this->checkManagementAfterSwitch($reader, $next, $sql, $replica, $name);
                    self::assertSame(1, $switch->getPort());
                    self::assertSame([1], $attempts, '管理入口不能调用订阅重连决策');
                    $replica->query('FLUSH BINARY LOGS');
                    $sql->query("INSERT INTO {$name} VALUES (4,40)");
                    $amounts = [];
                    $reader->setOnTransaction(static function (Transaction $tx) use ($reader, $b, &$amounts): void {
                        self::assertSources($reader->getState(), $b, $b, 0, 0);
                        $amounts[] = $tx->getEvents()[0]->getAfter()['amount'];
                        if (end($amounts) === 40) {
                            $reader->stop();
                        }
                    })->subscribe();
                    self::assertSame([330, 40], $amounts);
                    self::assertSame([1], $attempts, '重启应优先选择最后确认的地址');
                    $rotated = $reader->getCheckpoint();
                    self::assertNotSame($next->file, $rotated->file);
                    self::assertSame(self::executed($sql), $rotated->gtidSet);
                    // 原主配置中没有当前副本地址。再次换源，必须根据集合定位原主文件。
                    $sql->query("INSERT INTO {$name} VALUES (5,50)");
                    $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc): void {
                        self::assertSame(50, $tx->getEvents()[0]->getAfter()['amount']);
                        $cdc->stop();
                    })->subscribe();
                    $returned = $cdc->getCheckpoint();
                    self::assertSame($base->serverUuid, $returned->serverUuid);
                    self::assertSame(self::executed($sql), $returned->gtidSet);
                    // S374。断点地址仍列为备用时，两种重置均须在配置的主地址建立起点。
                    self::assertSame(0, (int) $replica->query(
                        "SELECT WAIT_FOR_EXECUTED_GTID_SET('{$returned->gtidSet}', 10) AS done")[0]['done']);
                    self::assertNotNull($returned->lastGtid);
                    $reset = $manager->reset(afterGtid: $returned->lastGtid);
                    self::assertSame($next->serverUuid, $reset->serverUuid);
                    self::assertSame($returned->lastGtid, $reset->lastGtid);
                    self::assertSame($returned->serverUuid, $original->reset()->serverUuid);
                    $this->checkTailFlushFailure($idle, $sql, $replica, $name, $a, $b);
                } finally {
                    if ($pending) {
                        $sql->query("XA ROLLBACK '{$name}'");
                    }
                    $sql->query("DROP TABLE IF EXISTS {$name}");
                    $replica->close();
                    $sql->close();
                }
            });
        } finally {
            $this->removeCheckpoint();
        }
    }

    /** S392、S393。在 B 的第一笔回调内停止，尾刷后的通知抛错。重启只读取第二笔。 */
    private function checkTailFlushFailure(
        MysqlCdc $reader, Connection $sql, Connection $replica, string $name, SourceInfo $a, SourceInfo $b,
    ): void {
        $sql->query("INSERT INTO {$name} VALUES (6,60)");
        $first = self::executed($sql);
        $sql->query("INSERT INTO {$name} VALUES (7,70)");
        $last = self::executed($sql);
        self::assertSame(0, (int) $replica->query(
            "SELECT WAIT_FOR_EXECUTED_GTID_SET('{$last}', 10) AS done")[0]['done']);
        $reader->getConfig()->setCheckpointBatchSize(2);
        $reader->getConfig()->setCheckpointInterval(60000);
        $failure = new TimeoutException('MySQL replication timed out');
        $order = [];
        $reader->setOnDisconnect(static fn() => self::fail('换源通知的异常不触发断线重试'))
            ->setOnSourceChanged(static function (SourceChangedEvent $event) use (
                $reader, $a, $b, $first, $failure, &$order,
            ): void {
                self::assertChange($reader, $event, $a, $b);
                $order[] = $event->getType();
                if ($event->getType() === SourceChangeType::DURABLE) {
                    self::assertSame(SubscriptionStatus::STOPPING, $reader->getState()->getStatus());
                    self::assertSame($first, $reader->getCheckpoint()->gtidSet);
                    throw $failure;
                }
            })
            ->setOnTransaction(static function (Transaction $tx) use ($reader, &$order): void {
                $order[] = $tx->getEvents()[0]->getAfter()['id'];
                $reader->stop();
            });
        $timeout = Timer::after(10000, $reader->stop(...));
        try {
            try {
                $reader->subscribe(StartupMode::RESUME);
                self::fail('尾刷后的通知异常必须传给调用方');
            } catch (TimeoutException $error) {
                self::assertSame($failure, $error);
            }
            self::assertSame([SourceChangeType::ACTIVE, 6, SourceChangeType::DURABLE], $order);
            $saved = $reader->initialize(StartupMode::RESUME);
            self::assertSame($b->serverUuid, $saved->serverUuid);
            self::assertSame($first, $saved->gtidSet);
            $reader->setOnSourceChanged(static fn() => self::fail('同源恢复不能补发通知'))
                ->subscribe(StartupMode::RESUME);
            self::assertSame([SourceChangeType::ACTIVE, 6, SourceChangeType::DURABLE, 7], $order);
            self::assertSame($last, $reader->getCheckpoint()->gtidSet);
        } finally {
            if (Timer::exists($timeout)) {
                Timer::clear($timeout);
            }
        }
    }

    /** S370 至 S373。沿用换源前的配置，读出三组，先跳到第二组，再跳到第三组。 */
    private function checkManagementAfterSwitch(
        MysqlCdc $reader, Checkpoint $confirmed, Connection $sql, Connection $replica, string $name,
    ): void {
        // 从配置移除 B 后，若当前主地址实际为 A，不得用 B 的位置读取 A。
        $primary = new MysqlCdc($this->config);
        try {
            $primary->initialize(StartupMode::RESUME);
            self::fail('管理入口不能跨 UUID 恢复');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::SERVER_CHANGED, $error->reason);
            self::assertStringContainsString($this->config->getHost() . ':' . $this->config->getPort(), $error->getMessage());
            self::assertStringContainsString($confirmed->serverUuid, $error->getMessage());
            self::assertStringContainsString($sql->query('SELECT @@server_uuid AS uuid')[0]['uuid'], $error->getMessage());
        }
        self::assertEquals($confirmed, $primary->getCheckpoint());
        $fresh = $reader->syncSchema();
        self::assertEquals(BinlogPosition::from($confirmed), BinlogPosition::from($fresh));
        self::assertSame($confirmed->sourceAddress, $fresh->sourceAddress);
        self::assertSame($confirmed->gtidSet, $fresh->gtidSet);
        $sets = [];
        foreach ([31 => 310, 32 => 320, 33 => 330] as $id => $amount) {
            $sql->query("INSERT INTO {$name} VALUES ({$id}, {$amount})");
            $sets[$id] = self::executed($sql);
        }
        self::assertSame(0, (int) $replica->query("SELECT WAIT_FOR_EXECUTED_GTID_SET('{$sets[33]}', 10) AS done")[0]['done']);
        $groups = [];
        foreach ($reader->events(StartupMode::RESUME) as $event) {
            self::assertFalse($event->type->isHeartbeat(), '未读到完整的三笔写入');
            if ($event->type->isNamedGtid()) {
                $groups[] = [(string) GtidIdentifier::fromGtid($event->data), $event->startPosition()];
                if (count($groups) === 3) {
                    break;
                }
            }
        }
        self::assertCount(3, $groups);
        self::assertSame(['id' => 31, 'amount' => 310], $reader->rows()->current()->after);
        self::assertEquals($fresh, $reader->getCheckpoint());
        $before32 = $reader->seekToGtid($groups[1][0]);
        self::assertSame($sets[31], $before32->gtidSet);
        self::assertSame($groups[1][1], $before32->position);
        $before33 = $reader->seekToPosition($fresh->file, $groups[2][1]);
        self::assertSame($sets[32], $before33->gtidSet);
        self::assertSame($groups[2][1], $before33->position);
        self::assertSame($fresh->sourceAddress, $before33->sourceAddress);
        self::assertEquals($before33, $reader->getCheckpoint());
    }

    private static function executed(Connection $sql): string
    {
        return (string) GtidSet::parse($sql->query('SELECT @@GLOBAL.gtid_executed AS g')[0]['g']);
    }
}
