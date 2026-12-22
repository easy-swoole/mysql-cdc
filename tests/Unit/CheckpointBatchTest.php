<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;
use WeakReference;

final class CheckpointBatchTest extends SubscriptionTestCase
{
    private Checkpoint $start;

    protected function setUp(): void
    {
        parent::setUp();
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT PRIMARY KEY)')], $this->store, null);
        $this->start = $this->store->load();
    }

    private function row(int $id, string $end = 'COMMIT'): array
    {
        return [$this->query('BEGIN'), ...$this->insert('t', $id), $this->query($end)];
    }

    public function testDefaultCommitsAfterEverySuccessfulCallback(): void
    {
        $positions = [$this->start->position];
        $session = new SubscriptionSession();
        $session->run($this->start, [...$this->row(1), ...$this->row(2), ...$this->row(3)], $this->store,
            function (Transaction $tx) use (&$positions): bool {
                self::assertSame(end($positions), $this->store->load()->position);
                $positions[] = $tx->getEndPosition();
                return false;
            });
        self::assertCount(4, $positions);
        self::assertSame($positions, $this->writes());
    }

    public function testOnlyBusinessTransactionsCountAndOldRowsAreReleased(): void
    {
        $events = [];
        $pos = [$this->start->position];
        for ($i = 1; $i <= 7; ++$i) {
            array_push($events, ...$this->row($i, $i === 2 ? 'ROLLBACK' : 'COMMIT'));
            $pos[] = $this->position;
            if ($i === 1) {
                $events[] = $this->query();
            }
        }
        $seen = [];
        $previous = null;
        (new SubscriptionSession(batchSize: 3, intervalMs: 60000))->run($this->start, $events, $this->store,
            function (Transaction $tx) use (&$seen, &$previous): bool {
                self::assertNull($previous?->get());
                $previous = WeakReference::create($tx->getEvents()[0]);
                self::assertSame(count($seen) === 1, $tx->isRolledBack());
                $seen[] = $this->store->load()->position;
                return false;
            });
        self::assertSame([$pos[0], $pos[0], $pos[0], $pos[3], $pos[3], $pos[3], $pos[6]], $seen);
        self::assertSame([$pos[0], $pos[3], $pos[6], $pos[7]], $this->writes());
    }

    public function testDeadlineNeverIncludesPartialTransactionOrHeartbeat(): void
    {
        $session = new SubscriptionSession(batchSize: 100, intervalMs: 20);
        $first = $this->row(1);
        $end = $this->position;
        $digest = $this->start->historyDigest;
        foreach ($first as $event) {
            $digest = BinlogHistory::extend($digest, $event);
        }
        $stream = (function () use ($first, $end, $digest, $session) {
            yield from $first;
            self::assertSame([$this->start->position], $this->writes());
            yield $this->query('BEGIN');
            usleep(30000);
            yield self::event(EventType::HEARTBEAT, self::FILE, 800);
            self::assertSame($digest, $this->store->load()->historyDigest);
            self::assertSame([$this->start->position, $end], $this->writes());
            yield self::event(EventType::HEARTBEAT_V2, self::FILE, 900);
            $session->stop();
            yield $this->query('ROLLBACK');
        })();
        $session->run($this->start, $stream, $this->store, static fn() => true);
        self::assertSame([$this->start->position, $end], $this->writes());
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testStopAndFailureHaveDifferentTailRules(bool $fail): void
    {
        $session = new SubscriptionSession(batchSize: 10);
        $stream = (function () {
            yield from $this->row(1);
            yield from $this->row(2);
            self::fail('stop 后不能预读下一笔');
        })();
        try {
            $session->run($this->start, $stream, $this->store, function (Transaction $tx) use ($session, $fail): void {
                if ($tx->getEvents()[0]->getAfter()['id'] === 2) {
                    $session->stop();
                    if ($fail) {
                        throw new RuntimeException('拒绝');
                    }
                }
            });
            self::assertFalse($fail);
        } catch (RuntimeException $error) {
            self::assertTrue($fail);
            self::assertSame('拒绝', $error->getMessage());
        }
        self::assertSame($fail ? $this->start->position : $this->position, $this->store->load()->position);
    }

    public function testExternalStopOnlySavesCompletedTransactions(): void
    {
        $session = new SubscriptionSession(batchSize: 10);
        $row = $this->row(1);
        $end = $this->position;
        $stream = (function () use ($row, $session) {
            yield from $row;
            yield $this->query('BEGIN');
            $session->stop();
            yield self::event(EventType::HEARTBEAT, self::FILE, 800);
        })();
        $session->run($this->start, $stream, $this->store, static fn() => true);
        self::assertSame([$this->start->position, $end], $this->writes());
    }

    public function testInterruptedCallbackRepeatsOnlyUnconfirmedSuffix(): void
    {
        $events = [...$this->row(1), ...$this->row(2), ...$this->row(3)];
        $third = $this->position;
        $tail = [...$this->row(4), ...$this->row(5)];
        $seen = [];
        $record = static function (Transaction $tx) use (&$seen): void {
            $seen[] = $tx->getEvents()[0]->getAfter()['id'];
            if (count($seen) === 5) {
                throw new RuntimeException('中断');
            }
        };
        try {
            (new SubscriptionSession(batchSize: 3))->run($this->start, [...$events, ...$tail], $this->store, $record);
            self::fail();
        } catch (RuntimeException $error) {
            self::assertSame('中断', $error->getMessage());
        }
        $this->store->close();
        $saved = $this->store->load();
        self::assertSame($third, $saved->position);
        $digest = $this->start->historyDigest;
        foreach ([...$events, ...$tail] as $event) {
            $digest = BinlogHistory::extend($digest, $event);
        }
        (new SubscriptionSession(batchSize: 3))->run($saved, $tail, $this->store, $record);
        self::assertSame([1, 2, 3, 4, 5, 4, 5], $seen);
        self::assertSame($digest, $this->store->load()->historyDigest);
        self::assertSame([$this->start->position, $third, $this->position], $this->writes());
    }

    public function testFailedBatchStopsAndRetriesFromDurablePosition(): void
    {
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec("CREATE TRIGGER reject BEFORE UPDATE ON cdc_checkpoint BEGIN SELECT RAISE(ABORT,'failure'); END");
        $events = [...$this->row(1), ...$this->row(2), ...$this->row(3)];
        $third = $this->position;
        array_push($events, ...$this->row(4));
        $seen = [];
        $accept = static function (Transaction $tx) use (&$seen): void {
            $seen[] = $tx->getEvents()[0]->getAfter()['id'];
        };
        try {
            (new SubscriptionSession(batchSize: 3))->run($this->start, $events, $this->store, $accept);
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
        }
        self::assertSame([1, 2, 3], $seen);
        self::assertEquals($this->start, $this->store->load());
        $db->exec('DROP TRIGGER reject');
        (new SubscriptionSession(batchSize: 3))->run($this->store->load(), $events, $this->store, $accept);
        self::assertSame([1, 2, 3, 1, 2, 3, 4], $seen);
        self::assertSame([$this->start->position, $third, $this->position], $this->writes());
    }

    private const XA = "X'61',X'',1";

    private function prepare(): array
    {
        return [$this->query('XA START ' . self::XA), ...$this->insert('t', 103),
            $this->query('XA END ' . self::XA), $this->nextEvent(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . 'a')];
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testSchemaAndPreparedImagesAdvanceTogether(bool $interrupt): void
    {
        $events = [...$this->row(101), ...$this->row(102), ...$this->prepare()];
        $p103 = $this->position;
        array_push($events, ...$this->row(104));
        $events[] = $this->query('ALTER TABLE t RENAME COLUMN id TO amount');
        $p105 = $this->position;
        $tail = [...$this->row(106), $this->query('XA COMMIT ' . self::XA)];
        $p107 = $this->position;
        array_push($tail, ...$this->row(108));
        $rows = [];
        $accept = static function (Transaction $tx) use (&$rows): void {
            if (!$tx->isDdl()) {
                $rows[] = $tx->getEvents()[0]->getAfter();
            }
        };
        if ($interrupt) {
            $stream = (static function () use ($events, $tail) {
                yield from $events;
                yield from array_slice($tail, 0, 4);
                throw new RuntimeException('中断');
            })();
            try {
                (new SubscriptionSession(batchSize: 100))->run($this->start, $stream, $this->store, $accept);
                self::fail();
            } catch (RuntimeException $e) {
                self::assertSame('中断', $e->getMessage());
            }
            $this->store->close();
            self::assertSame($p105, $this->store->load()->position);
            self::assertSame([self::XA], array_column($this->store->pendingXa(), 'xid'));
            self::assertSame(['amount' => 106], array_pop($rows));
            $events = [];
        }
        (new SubscriptionSession(batchSize: 100))->run($this->store->load(), [...$events, ...$tail], $this->store, $accept);
        self::assertSame([['id' => 101], ['id' => 102], ['id' => 104], ['amount' => 106],
            ['id' => 103], ['amount' => 108]], $rows);
        self::assertSame([$this->start->position, $p103, $p105, $p107, $this->position], $this->writes());
        self::assertSame([], $this->store->pendingXa());
    }

    #[TestWith(['rollback'])]
    #[TestWith(['skip'])]
    #[TestWith(['reject'])]
    #[TestWith(['throw'])]
    public function testXaDecisionMergesOrDiscardsPendingRows(string $decision): void
    {
        $events = $decision === 'rollback' ? $this->prepare() : [];
        $writes = [$this->start->position];
        if ($events) {
            $writes[] = $this->position;
        }
        array_push($events, ...$this->row(1));
        $events[] = $this->query('XA ROLLBACK ' . self::XA);
        $callbacks = [];
        try {
            (new SubscriptionSession(batchSize: 10))->run($this->start, $events, $this->store,
                static function (Transaction $tx) use (&$callbacks): void {
                    $callbacks[] = $tx->getStatus()->name;
                }, static fn() => $decision === 'throw' ? throw new RuntimeException('拒绝') : $decision === 'skip');
            self::assertContains($decision, ['rollback', 'skip']);
            $writes[] = $this->position;
        } catch (CheckpointException $error) {
            self::assertSame('reject', $decision);
            self::assertSame(CheckpointError::XA_NOT_FOUND, $error->reason);
        } catch (RuntimeException $error) {
            self::assertSame('throw', $decision);
            self::assertSame('拒绝', $error->getMessage());
        }
        self::assertSame($decision === 'rollback' ? ['COMMITTED', 'ROLLED_BACK'] : ['COMMITTED'], $callbacks);
        self::assertSame($writes, $this->writes());
        self::assertSame([], $this->store->pendingXa());
    }

    public function testRotationMergesProgressAndResetsBatch(): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $decoder = new EventDecoder(Checksum::CRC32);
        $format = $decoder->decode(hex2bin($lines[13]));
        $set = $decoder->decode(hex2bin($lines[14]));
        $stream = (function () use ($format, $set) {
            yield from $this->row(1);
            yield $this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.2');
            yield $format;
            self::assertSame([$this->start->position], $this->writes());
            yield $set;
            $saved = $this->store->load();
            self::assertSame(['log.2', 157, 123], [$saved->file, $saved->position, $saved->eventTimestamp]);
            self::assertSame(BinlogHistory::extend(BinlogHistory::extend(null, $format), $set), $saved->historyDigest);
            $this->position = $saved->position;
            yield from $this->row(2);
            self::assertSame([$this->start->position, 157], $this->writes());
        })();
        (new SubscriptionSession(batchSize: 2))->run($this->start, $stream, $this->store, static fn() => true);
        self::assertSame([$this->start->position, 157, $this->position], $this->writes());
    }
}
