<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\TransactionLimitException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;

final class TransactionLimitTest extends SubscriptionTestCase
{
    private Checkpoint $start;

    protected function setUp(): void
    {
        parent::setUp();
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $this->start = $this->store->load();
    }

    private static function limited(
        int $events = 0, int $bytes = 0,
    ): SubscriptionSession {
        $limits = TransactionLimits::fromConfig(new Config(['maxTransactionEvents' => $events, 'maxTransactionBytes' => $bytes]));
        return new SubscriptionSession(limits: $limits);
    }

    /** 同一个 WRITE_ROWS 内多行。 */
    private function rows(int $count): array
    {
        [$map, $first] = $this->insert('t', 1);
        $this->position = $map->nextPosition;
        $body = substr($first->raw, 19);
        for ($id = 2; $id <= $count; ++$id) {
            $body .= pack('CV', 0, $id);
        }
        return [$map, $this->nextEvent(EventType::WRITE_ROWS, $body)];
    }

    private function rejected(SubscriptionSession $session, array $events): TransactionLimitException
    {
        $before = $this->store->load();
        $pending = $this->store->pendingXa();
        try {
            $session->subscribe($before, $events, $this->store,
                new SubscriptionOptions(static fn() => self::fail('不得交付超限事务')));
            self::fail('应拒绝超限事务');
        } catch (TransactionLimitException $error) {
            self::assertSame(self::FILE, $error->binlogFile);
            self::assertSame($this->start->position, $error->startPosition);
            self::assertEquals($before, $this->store->load());
            self::assertSame($pending, $this->store->pendingXa());
            return $error;
        }
    }

    public function testRowCountResetsOnlyAtGroupBoundary(): void
    {
        $events = [$this->query('BEGIN'), ...$this->rows(3), $this->query('COMMIT')];
        $error = $this->rejected(self::limited(2), $events);
        self::assertSame('maxTransactionEvents', $error->limitName);
        self::assertSame(2, $error->limit);
        self::assertSame(3, $error->actual);
        $counts = [];
        $record = static function (Transaction $tx) use (&$counts): void {
            $counts[] = count($tx->getEvents());
        };
        self::limited(3)->subscribe($this->start, $events, $this->store, new SubscriptionOptions($record));
        $events = [];
        for ($i = 0; $i < 2; ++$i) {
            array_push($events, $this->query('BEGIN'), ...$this->rows(2));
            $events[] = $this->query('COMMIT');
        }
        self::limited(2)->subscribe($this->store->load(), $events, $this->store, new SubscriptionOptions($record));
        self::assertSame([3, 2, 2], $counts);
    }

    public function testDdlAndRowsShareLimit(): void
    {
        $events = [$this->query('BEGIN'), $this->query('CREATE TABLE u (id INT)'),
            ...$this->insert('u', 1), $this->query('COMMIT')];
        self::assertSame(2, $this->rejected(self::limited(1), $events)->actual);
        self::assertArrayNotHasKey('u', $this->store->load()->tables);
    }

    public function testPhysicalSpanIncludesGtidAndCommitButNotHeartbeat(): void
    {
        $gtid = $this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', 105));
        $events = [$gtid, $this->query('BEGIN'), ...$this->rows(3),
            self::event(EventType::HEARTBEAT, self::FILE, $this->position), $this->query('COMMIT')];
        $bytes = $this->position - $this->start->position;
        foreach ([$gtid, $events[3], $events[5]] as $event) {
            $actual = $event->nextPosition - $this->start->position;
            $error = $this->rejected(self::limited(bytes: $actual - 1), $events);
            self::assertFalse($error->declared);
            self::assertSame('maxTransactionBytes', $error->limitName);
            self::assertSame($actual, $error->actual);
            self::assertSame($actual - 1, $error->limit);
            self::assertSame($gtid->data->identifier(), $error->gtid);
        }
        self::limited(bytes: $bytes)->subscribe($this->start, $events, $this->store);
        self::assertSame($this->position, $this->store->load()->position);
    }

    public function testByteLimitStartsAtBeginWhenGtidIsAbsent(): void
    {
        $events = [$this->query('BEGIN'), ...$this->insert('t', 1, 'other'), $this->query('COMMIT')];
        $size = $this->position - $this->start->position;
        $error = $this->rejected(self::limited(bytes: $size - 1), $events);
        self::assertNull($error->gtid);
        self::assertSame($size, $error->actual);
        self::limited(bytes: $size)->subscribe($this->start, $events, $this->store,
            new SubscriptionOptions(static fn() => self::fail()));
        self::assertSame($this->position, $this->store->load()->position);
    }

    public function testSeekChecksInheritedPrepareAndKeepsOfficialSchema(): void
    {
        $xa = "X'61',X'',1";
        $this->session->subscribe($this->start, [
            $this->query("XA START {$xa}"), ...$this->rows(3), $this->query("XA END {$xa}"),
            $this->xaPrepare('a'),
        ], $this->store);
        $base = $this->store->load();
        $pending = $this->store->pendingXa();
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            self::limited(2)->seek($base, [$this->query('CREATE TABLE u (id INT)'),
                $this->query("XA COMMIT {$xa}")], $stage);
            self::fail();
        } catch (TransactionLimitException $error) {
            self::assertSame($this->start->position, $error->startPosition);
            self::assertSame(3, $error->actual);
            $db = new PDO('sqlite:' . $stage->path);
            self::assertSame('u', $db->query('SELECT table_name FROM cdc_schema_delta')->fetchColumn());
            unset($db);
            self::assertEquals($base, $this->store->load());
            self::assertSame($pending, $this->store->pendingXa());
        } finally {
            $stage->close();
            $lock->release();
            unlink($this->store->path . '.lock');
        }
    }

    #[TestWith(['COMMIT'])]
    #[TestWith(['ROLLBACK'])]
    public function testPreparedBranchIsCheckedAgainOnRestart(string $decision): void
    {
        $xa = "X'61',X'',1";
        $prepare = [$this->query("XA START {$xa}"), ...$this->rows(3), $this->query("XA END {$xa}"),
            $this->xaPrepare('a')];
        $bytes = $this->position - $this->start->position;
        $this->rejected(self::limited(2), $prepare);
        self::assertSame([], $this->store->pendingXa());
        $this->session->subscribe($this->start, $prepare, $this->store);
        $this->store->close();
        $end = [$this->query("XA {$decision} {$xa}")];
        self::assertSame(3, $this->rejected(self::limited(2), $end)->actual);
        self::assertSame($bytes, $this->rejected(self::limited(bytes: $bytes - 1), $end)->actual);
        self::assertCount(1, $this->store->pendingXa());
        self::limited(3, $bytes)->subscribe($this->store->load(), $end, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$restored): void {
                $restored = $tx;
            }));
        self::assertCount(3, $restored->getEvents());
        self::assertSame($decision === 'ROLLBACK', $restored->isRolledBack());
        self::assertSame([], $this->store->pendingXa());
    }
}
