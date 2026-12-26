<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionStatus;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;

final class RollbackTest extends SubscriptionTestCase
{
    private int $first;
    private const XA = "X'61',X'',1";

    protected function setUp(): void
    {
        parent::setUp();
        $this->session->subscribe($this->initial, [
            $first = $this->query('CREATE TABLE t (id INT) ENGINE=InnoDB'),
            $this->query('CREATE TABLE m (id INT) ENGINE=MyISAM'),
        ], $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $this->first = $first->nextPosition;
        $this->initial = $this->store->load();
    }

    #[TestWith(['rows'])]
    #[TestWith(['subscribe'])]
    #[TestWith(['seek'])]
    public function testDdlRollbackStopsAllCompleteStreams(string $entry): void
    {
        $events = [$this->query('BEGIN'), $this->query('ALTER TABLE t RENAME COLUMN id TO b'),
            $this->query('ROLLBACK'), $this->query('BEGIN'), ...$this->insert('t', 42), $this->query('COMMIT')];
        try {
            if ($entry === 'rows') {
                foreach ((new SchemaDecoder($this->initial))->stream($events) as $row) {
                    self::fail('不能用回滚的结构映射后续行');
                }
            } elseif ($entry === 'seek') {
                $this->session->seek($this->initial, $events, $this->store);
            } else {
                $this->consume($events);
            }
            self::fail('应在 ROLLBACK 处停止');
        } catch (BinlogException $error) {
            self::assertStringContainsString('含 DDL 的事务回滚', $error->getMessage());
            self::assertEquals($this->initial, $this->store->load());
        }
    }

    public function testPriorCommittedDdlDoesNotAffectFollowingRollback(): void
    {
        $events = [$this->query('ALTER TABLE t RENAME COLUMN id TO b'), $this->query('BEGIN'),
            ...$this->insert('t', 42), $this->query('ROLLBACK')];
        $rows = iterator_to_array((new SchemaDecoder($this->initial))->stream($events));
        self::assertSame(['b' => 42], $rows[0]->after);
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testMixedEnginesAndFilteredRollbackAreAcknowledged(bool $returnFalse): void
    {
        $events = [
            $this->query('BEGIN'), ...$this->insert('t', 7), ...$this->insert('m', 9),
            $rollback = $this->query('ROLLBACK'), $this->query('BEGIN'), ...$this->insert('t', 8),
            $this->query('COMMIT'),
        ];
        $applied = $statuses = [];
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(function (Transaction $tx) use ($rollback, &$statuses, &$applied, $returnFalse) {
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
                self::assertSame($rollback->nextPosition, $this->store->load()->position);
                $applied[] = $tx->getEvents()[0]->getAfter()['id'];
            }));
        self::assertSame([TransactionStatus::ROLLED_BACK, TransactionStatus::COMMITTED], $statuses);
        self::assertSame([8], $applied);
        self::assertSame($this->position, $this->store->load()->position);
    }

    private function branch(string $database = 'test'): array
    {
        return [$this->query('XA START ' . self::XA), ...$this->insert('t', 7, $database),
            $this->query('XA END ' . self::XA)];
    }

    public function testDirectRollbackRetriesEntireBranchWithoutPrepare(): void
    {
        $events = [...$this->branch(), $this->query('XA ROLLBACK ' . self::XA)];
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec('DROP TABLE cdc_xa_transaction');
        $failure = new RuntimeException('回调失败');
        try {
            $this->session->subscribe($this->initial, $events, $this->store,
                new SubscriptionOptions(static fn() => throw $failure));
            self::fail('必须交付本段回滚');
        } catch (RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($this->initial, $this->store->load());
        (new SubscriptionSession())->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx): void {
                self::assertTrue($tx->isRolledBack());
                self::assertSame(self::XA, $tx->getXaId());
                self::assertNull($tx->getPrepareGtid());
                self::assertSame(['id' => 7], $tx->getEvents()[0]->getAfter());
            }));
        self::assertSame($this->position, $this->store->load()->position);
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testDirectRollbackRequiresMatchingEnd(bool $mismatch): void
    {
        $events = $this->branch();
        if (!$mismatch) {
            $this->position -= strlen(array_pop($events)->raw);
        }
        $events[] = $this->query('XA ROLLBACK ' . ($mismatch ? "X'61',X'',2" : self::XA));
        try {
            $this->consume($events);
            self::fail('不能确认未结束或标识不一致的分支');
        } catch (BinlogException $error) {
            self::assertEquals($this->initial, $this->store->load());
        }
    }

    public function testEmptyAndForeignRollbacksNeedNoCallback(): void
    {
        $this->consume([$this->query('BEGIN'), $this->query('ROLLBACK'),
            ...$this->branch('archive'), $prepare = $this->xaPrepare('a'), $this->query('XA ROLLBACK ' . self::XA)]);
        self::assertSame([$this->first, $this->initial->position, $prepare->nextPosition, $this->position], $this->writes());
        self::assertSame([], $this->store->pendingXa());
    }

    #[TestWith([CheckpointError::XA_NOT_FOUND])]
    #[TestWith([CheckpointError::INVALID_XA])]
    public function testIndependentRollbackMustRestoreBeforeAck(CheckpointError $reason): void
    {
        if ($reason === CheckpointError::INVALID_XA) {
            $this->consume([...$this->branch(), $this->xaPrepare('a')]);
            (new PDO('sqlite:' . $this->store->path))->exec("UPDATE cdc_xa_transaction SET payload = X'00'");
        }
        $before = $this->store->load();
        try {
            (new SubscriptionSession())->subscribe($before, [$this->query('XA ROLLBACK ' . self::XA),
                $this->query('TRUNCATE TABLE t')], $this->store,
                new SubscriptionOptions(static fn() => self::fail('不能越过损坏分支'), $reason === CheckpointError::INVALID_XA ? static fn() => self::fail('损坏不能触发缺失决策') : null));
            self::fail('不能忽略未知或损坏的准备段');
        } catch (CheckpointException $error) {
            self::assertSame($reason, $error->reason);
        }
        self::assertEquals($before, $this->store->load());
    }

    #[TestWith([true])]
    #[TestWith([false])]
    #[TestWith([null])]
    #[TestWith([1])]
    #[TestWith(['false'])]
    public function testMissingDecisionAndStop(mixed $answer): void
    {
        $events = [$this->query(), $this->query(), $end = $this->query('XA COMMIT ' . self::XA),
            $this->query('TRUNCATE TABLE t')];
        $calls = 0;
        try {
            $this->session->subscribe($this->initial, $events, $this->store,
                new SubscriptionOptions(static fn() => self::fail(), function (Transaction $tx) use ($answer, &$calls) {
                    ++$calls;
                    self::assertSame(self::XA, $tx->getXaId());
                    self::assertFalse($tx->hasEvents());
                    self::assertTrue($tx->isCommitted());
                    $this->stopping = true;
                    return $answer;
                }));
            self::assertTrue($answer);
        } catch (CheckpointException $error) {
            self::assertNotSame(true, $answer);
            self::assertSame(CheckpointError::XA_NOT_FOUND, $error->reason);
        }
        self::assertSame(1, $calls);
        self::assertSame($answer === true ? $end->nextPosition : $this->initial->position, $this->store->load()->position);
    }

    public function testDecisionExceptionDoesNotFlushEarlierEmptyTransactions(): void
    {
        $failure = new \RuntimeException('未完成决策');
        try {
            $this->session->subscribe($this->initial, [
                $this->query(), $this->query(), $this->query('XA ROLLBACK ' . self::XA),
            ], $this->store, new SubscriptionOptions(static fn() => self::fail(), static fn() => throw $failure));
            self::fail('决策异常应向上传递');
        } catch (\RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($this->initial, $this->store->load());
    }

    public function testDuplicatePrepareAndExplicitRemoval(): void
    {
        $this->consume([...$this->branch(), $this->xaPrepare('a')]);
        $checkpoint = $this->store->load();
        $pending = $this->store->pendingXa();
        $db = new PDO('sqlite:' . $this->store->path);
        self::assertSame($db->query('SELECT length(payload) +
            (SELECT sum(length(payload)) FROM cdc_xa_chunk) FROM cdc_xa_transaction')->fetchColumn(),
            $pending[0]['payload_bytes']);
        try {
            (new SubscriptionSession())->subscribe($checkpoint, [...$this->branch(), $this->xaPrepare('a')], $this->store);
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::XA_ALREADY_EXISTS, $error->reason);
        }
        self::assertSame($pending, $this->store->pendingXa());
        $this->store->forgetPendingXa(self::XA);
        self::assertSame([], $this->store->pendingXa());
        self::assertEquals($checkpoint, $this->store->load());
        $this->expectException(CheckpointException::class);
        $this->store->forgetPendingXa(self::XA);
    }

    public function testOptionalCreateChecksOnlyEffectiveConstraints(): void
    {
        $ddl = 'CREATE TABLE IF NOT EXISTS test.%s (id INT, FOREIGN KEY(id) REFERENCES m(id) ON DELETE CASCADE)';
        $sql = sprintf($ddl, 't');
        $create = $this->nextEvent(EventType::QUERY, pack('VVCvv', 1, 0, 5, 0, 0) . "other\0" . $sql);
        $seen = [];
        (new SubscriptionSession(checkCascades: true))->subscribe($this->initial, [$create], $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                $event = $tx->getDdlEvents()[0];
                $seen[] = $event->getSql();
                $change = $event->getSchemaChanges()[0];
                self::assertSame($change->beforeSchema, $change->afterSchema);
            }));
        self::assertSame([$sql], $seen);
        $saved = $this->store->load();
        self::assertSame($create->nextPosition, $saved->position);
        self::assertSame($this->initial->tables, $saved->tables);
        try {
            (new SubscriptionSession(checkCascades: true))->subscribe($saved, [$this->query(sprintf($ddl, 'child'))],
                $this->store, new SubscriptionOptions(static fn() => self::fail()));
            self::fail('新表的级联外键应在交付前拒绝');
        } catch (BinlogException $error) {
            self::assertStringContainsString('级联外键', $error->getMessage());
        }
        self::assertEquals($saved, $this->store->load());
    }

    #[TestWith(['CASCADE'])]
    #[TestWith(['SET NULL'])]
    public function testCascadeRejectedBeforeAlter(string $action): void
    {
        $statement = "ALTER TABLE t ADD COLUMN n INT, ADD FOREIGN KEY(id) REFERENCES m(id) ON UPDATE {$action}";
        try {
            (new SubscriptionSession(checkCascades: true))->subscribe($this->initial, [$this->query($statement)],
                $this->store, new SubscriptionOptions(static fn() => self::fail()));
            self::fail();
        } catch (BinlogException $error) {
            self::assertStringContainsString('级联外键', $error->getMessage());
        }
        self::assertEquals($this->initial, $this->store->load());
    }

    public function testRollbackAckFailureRetainsPendingAndConfirmedTransaction(): void
    {
        $gtid = fn(int $number) => $this->nextEvent(EventType::GTID,
            "\0" . str_repeat("\xab", 16) . pack('P', $number));
        $this->session->subscribe($this->initial, [$gtid(100), $this->query('XA START ' . self::XA),
            ...$this->insert('t', 7), ...$this->insert('t', 9),
            $this->query('XA END ' . self::XA), $this->xaPrepare('a'), $gtid(101),
            $this->query('BEGIN'), ...$this->insert('t', 8), $this->query('COMMIT')], $this->store,
            new SubscriptionOptions(static function (Transaction $tx): void {
                self::assertTrue($tx->isCommitted());
                self::assertSame(['id' => 8], $tx->getEvents()[0]->getAfter());
            }));
        $before = $this->store->load();
        self::assertSame($this->position, $before->position);
        self::assertSame(2, $this->store->pendingXa()[0]['event_count']);
        $end = [$gtid(102), $this->query('XA ROLLBACK ' . self::XA)];
        $seen = [];
        $retry = function (?RuntimeException $failure = null) use ($end, &$seen): void {
            $this->store->close();
            (new SubscriptionSession())->subscribe($this->store->load(), $end, $this->store,
                new SubscriptionOptions(static function (Transaction $tx) use (&$seen, $failure): void {
                    self::assertTrue($tx->isRolledBack());
                    self::assertSame(self::XA, $tx->getXaId());
                    self::assertSame('abababab-abab-abab-abab-abababababab:100', $tx->getPrepareGtid());
                    self::assertSame('abababab-abab-abab-abab-abababababab:102', $tx->getGtid());
                    self::assertSame(['id'], $tx->getEvents()[0]->getSchema()->getColumnNames());
                    $seen[] = array_map(static fn($event) => $event->getAfter(), iterator_to_array($tx->getEvents()));
                    if ($failure !== null) {
                        throw $failure;
                    }
                }));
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
        self::assertSame($this->position, $this->store->load()->position);
        self::assertSame([], $this->store->pendingXa());
    }
}
