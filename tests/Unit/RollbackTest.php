<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionStatus;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;

final class RollbackTest extends SubscriptionTestCase
{
    private const XA = "X'61',X'',1";

    protected function setUp(): void
    {
        parent::setUp();
        $this->session->run($this->initial, [
            self::query(300, 'CREATE TABLE t (id INT) ENGINE=InnoDB'),
            self::query(400, 'CREATE TABLE m (id INT) ENGINE=MyISAM'),
        ], $this->store, static fn(Transaction $tx) => self::assertTrue($tx->isDdl()));
        $this->initial = $this->store->load();
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testMixedEnginesAndFilteredRollbackAreAcknowledged(bool $returnFalse): void
    {
        $events = [
            self::query(500, 'BEGIN'), ...self::insert(600, 't', 7), ...self::insert(700, 'm', 9),
            self::query(800, 'ROLLBACK'), self::query(900, 'BEGIN'), ...self::insert(1000, 't', 8),
            self::query(1100, 'COMMIT'),
        ];
        $applied = $statuses = [];
        $this->session->run($this->initial, $events, $this->store,
            function (Transaction $tx) use (&$statuses, &$applied, $returnFalse) {
                $statuses[] = $tx->getStatus();
                self::assertNotSame($tx->isCommitted(), $tx->isRolledBack());
                if ($tx->isRolledBack()) {
                    $engines = $ids = $nonTransactional = [];
                    foreach ($tx->getEvents() as $event) {
                        self::assertNull($event->getBefore());
                        $ids[] = $event->getAfter()['id'];
                        $engines[] = $event->getSchema()->engine;
                        if ($event->getSchema()->engine === 'MYISAM') {
                            $nonTransactional[] = $event->getAfter()['id'];
                        }
                    }
                    self::assertSame([7, 9], $ids);
                    self::assertSame(['INNODB', 'MYISAM'], $engines);
                    self::assertSame([9], $nonTransactional);
                    if ($returnFalse) {
                        return false;
                    }
                    return;
                }
                self::assertSame(800, $this->store->load()->position);
                $applied[] = $tx->getEvents()[0]->getAfter()['id'];
            });
        self::assertSame([TransactionStatus::ROLLED_BACK, TransactionStatus::COMMITTED], $statuses);
        self::assertSame([8], $applied);
        self::assertSame(1100, $this->store->load()->position);
    }

    private static function branch(string $database = 'test'): array
    {
        return [self::query(500, 'XA START ' . self::XA), ...self::insert(600, 't', 7, $database),
            self::query(700, 'XA END ' . self::XA)];
    }

    private static function prepare(int $end = 800): Event
    {
        return self::event(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . 'a', $end);
    }

    public function testDirectRollbackRetriesEntireBranchWithoutPrepare(): void
    {
        $events = [...self::branch(), self::query(800, 'XA ROLLBACK ' . self::XA)];
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec('DROP TABLE cdc_xa_transaction');
        $failure = new RuntimeException('回调失败');
        try {
            $this->session->run($this->initial, $events, $this->store, static fn() => throw $failure);
            self::fail('必须交付本段回滚');
        } catch (RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($this->initial, $this->store->load());
        (new SubscriptionSession())->run($this->store->load(), $events, $this->store, static function (Transaction $tx): void {
            self::assertTrue($tx->isRolledBack());
            self::assertSame(self::XA, $tx->getXaId());
            self::assertNull($tx->getPrepareGtid());
            self::assertSame(['id' => 7], $tx->getEvents()[0]->getAfter());
        });
        self::assertSame(800, $this->store->load()->position);
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testDirectRollbackRequiresMatchingEnd(bool $mismatch): void
    {
        $events = self::branch();
        if (!$mismatch) {
            array_pop($events);
        }
        $events[] = self::query(800, 'XA ROLLBACK ' . ($mismatch ? "X'61',X'',2" : self::XA));
        try {
            $this->consume($events);
            self::fail('不能确认未结束或标识不一致的分支');
        } catch (BinlogException $error) {
            self::assertEquals($this->initial, $this->store->load());
        }
    }

    public function testEmptyAndForeignRollbacksNeedNoCallback(): void
    {
        $this->consume([self::query(440, 'BEGIN'), self::query(480, 'ROLLBACK'),
            ...self::branch('archive'), self::prepare(), self::query(900, 'XA ROLLBACK ' . self::XA)]);
        self::assertSame([300, 400, 800, 900], $this->writes());
        self::assertSame([], $this->store->pendingXa());
    }

    #[TestWith([CheckpointError::XA_NOT_FOUND])]
    #[TestWith([CheckpointError::INVALID_XA])]
    public function testIndependentRollbackMustRestoreBeforeAck(CheckpointError $reason): void
    {
        if ($reason === CheckpointError::INVALID_XA) {
            $this->consume([...self::branch(), self::prepare()]);
            (new PDO('sqlite:' . $this->store->path))->exec("UPDATE cdc_xa_transaction SET payload = X'00'");
        }
        $before = $this->store->load();
        try {
            (new SubscriptionSession())->run($before, [self::query(900, 'XA ROLLBACK ' . self::XA),
                self::query(1000, 'TRUNCATE TABLE t')], $this->store, static fn() => self::fail('不能越过损坏分支'));
            self::fail('不能忽略未知或损坏的准备段');
        } catch (CheckpointException $error) {
            self::assertSame($reason, $error->reason);
        }
        self::assertEquals($before, $this->store->load());
    }

    public function testRollbackAckFailureRetainsPendingAndConfirmedTransaction(): void
    {
        $gtid = static fn(int $number, int $end) => self::event(EventType::GTID,
            "\0" . str_repeat("\xab", 16) . pack('P', $number), $end);
        $this->session->run($this->initial, [$gtid(100, 450), self::query(550, 'XA START ' . self::XA),
            ...self::insert(650, 't', 7), ...self::insert(750, 't', 9),
            self::query(850, 'XA END ' . self::XA), self::prepare(900), $gtid(101, 950),
            self::query(1000, 'BEGIN'), ...self::insert(1100, 't', 8), self::query(1200, 'COMMIT')], $this->store,
            static function (Transaction $tx): void {
                self::assertTrue($tx->isCommitted());
                self::assertSame(['id' => 8], $tx->getEvents()[0]->getAfter());
            });
        $before = $this->store->load();
        self::assertSame(1200, $before->position);
        self::assertSame(2, $this->store->pendingXa()[0]['event_count']);
        $end = [$gtid(102, 1250), self::query(1350, 'XA ROLLBACK ' . self::XA)];
        $seen = [];
        $retry = function (?RuntimeException $failure = null) use ($end, &$seen): void {
            $this->store->close();
            (new SubscriptionSession())->run($this->store->load(), $end, $this->store,
                static function (Transaction $tx) use (&$seen, $failure): void {
                    self::assertTrue($tx->isRolledBack());
                    self::assertSame(self::XA, $tx->getXaId());
                    self::assertSame('abababab-abab-abab-abab-abababababab:100', $tx->getPrepareGtid());
                    self::assertSame('abababab-abab-abab-abab-abababababab:102', $tx->getGtid());
                    self::assertSame(['id'], $tx->getEvents()[0]->getSchema()->getColumnNames());
                    $seen[] = array_map(static fn($event) => $event->getAfter(), $tx->getEvents());
                    if ($failure !== null) {
                        throw $failure;
                    }
                });
        };
        $failure = new RuntimeException('回滚回调失败');
        try {
            $retry($failure);
            self::fail('回调失败必须向上传播');
        } catch (RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($before, $this->store->load());
        self::assertCount(1, $this->store->pendingXa());
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec("CREATE TRIGGER fail_ack AFTER UPDATE ON cdc_checkpoint
            BEGIN SELECT RAISE(ABORT, '确认失败'); END");
        try {
            $retry();
            self::fail('确认失败必须向上传播');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
        }
        self::assertEquals($before, $this->store->load());
        self::assertCount(1, $this->store->pendingXa());
        $db->exec('DROP TRIGGER fail_ack');
        $retry();
        self::assertSame(array_fill(0, 3, [['id' => 7], ['id' => 9]]), $seen);
        self::assertSame(1350, $this->store->load()->position);
        self::assertSame([], $this->store->pendingXa());
    }
}
