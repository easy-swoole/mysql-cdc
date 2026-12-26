<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Runtime\SubscriptionMonitor;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;
use EasySwoole\MysqlCdc\SubscriptionStatus;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use Fiber;
use PHPUnit\Framework\Attributes\PreserveGlobalState;
use PHPUnit\Framework\Attributes\RunTestsInSeparateProcesses;
use PHPUnit\Framework\Attributes\TestWith;

#[RunTestsInSeparateProcesses]
#[PreserveGlobalState(false)]
final class SubscriptionStopTest extends SubscriptionTestCase
{
    protected function setUp(): void
    {
        require_once __DIR__ . '/../Support/SubscriptionFileHooks.php';
        parent::setUp();
    }

    /** S396。锁竞争失败后可以再订阅，重入失败不能替换正在拿锁的 Runner。 */
    public function testStopDuringLockAcquisition(): void
    {
        $cdc = new MysqlCdc(new Config(['serverId' => 99, 'sqlitePath' => $this->store->path]));
        $cdc->setOnTransaction(static fn() => self::fail('拿锁时已停止'));
        $lock = new SubscriptionLock($this->store->path);
        try {
            try {
                $cdc->subscribe();
                self::fail('其他订阅仍持有锁');
            } catch (SubscriptionLockedException) {
                self::assertSame(SubscriptionStatus::IDLE, $cdc->getState()->getStatus());
            } finally {
                $lock->release();
            }

            $running = new Fiber($cdc->subscribe(...));
            self::assertSame('lock', $running->start());
            self::assertSame(SubscriptionStatus::INITIALIZING, $cdc->getState()->getStatus());
            $cdc->stop();
            try {
                $cdc->subscribe();
                self::fail('同一实例不可重入');
            } catch (SubscriptionLockedException) {
                self::assertSame(SubscriptionStatus::STOPPING, $cdc->getState()->getStatus());
            }
            $running->resume();
            self::assertTrue($running->isTerminated());
            self::assertSame(SubscriptionStatus::IDLE, $cdc->getState()->getStatus());
            self::assertSame([], $this->writes());
        } finally {
            unlink($this->store->path . '.lock');
        }
    }

    /** S397。准备块恢复到匿名文件期间停止，下一轮再读同一结束段。 */
    #[TestWith(['COMMIT', 'test'])]
    #[TestWith(['ROLLBACK', 'db'])]
    public function testStopDuringXaRestore(string $decision, string $database): void
    {
        $xid = "X'61',X'',1";
        $prepare = [$this->query('CREATE TABLE t (id INT)'), $this->query("XA START {$xid}"),
            ...$this->insert('t', 7), $this->query("XA END {$xid}"),
            $this->xaPrepare('a')];
        $this->session->subscribe($this->initial, $prepare, $this->store);
        $start = $this->store->load();
        self::assertSame(438, $start->position);

        // 两个默认库名相差两字节，使两种结束段都恰好结束于 540。
        $end = [$this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', 2)),
            $this->nextEvent(EventType::QUERY, pack('VVCvv', 1, 0, strlen($database), 0, 0)
                . $database . "\0XA {$decision} {$xid}")];
        $monitor = new SubscriptionMonitor();
        $session = new SubscriptionSession(monitor: $monitor, buffer: new BufferOptions(1),
            stopping: fn() => $this->stopping);
        $running = new Fiber(fn() => $session->subscribe($start, $end, $this->store,
            new SubscriptionOptions(static fn() => self::fail('停止后不能交付')),
            onFirstGroup: static fn() => self::fail('停止的首组不能重置重试计数')));
        self::assertSame('spill', $running->start());
        $this->stopping = true;
        $running->resume();
        self::assertTrue($running->isTerminated());
        self::assertSame(0, $monitor->snapshot()->getProcessedTransactions());
        $this->store->close();
        self::assertEquals($start, $this->store->load());
        self::assertSame([$xid], array_column($this->store->pendingXa(), 'xid'));

        $seen = [];
        (new SubscriptionSession())->subscribe($this->store->load(), $end, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                $seen[] = [$tx->getXaId(), $tx->isCommitted(), $tx->getEvents()[0]->getAfter()];
            }));
        self::assertSame([[$xid, $decision === 'COMMIT', ['id' => 7]]], $seen);
        self::assertSame(540, $this->store->load()->position);
        self::assertSame([], $this->store->pendingXa());
    }
}
