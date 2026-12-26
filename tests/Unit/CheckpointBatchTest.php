<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\TableFilter;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Runtime\SubscriptionMonitor;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\SubscriptionStatus;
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
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT PRIMARY KEY)')], $this->store);
        $this->start = $this->store->load();
    }

    private function row(int $id, string $end = 'COMMIT'): array
    {
        return [$this->query('BEGIN'), ...$this->insert('t', $id), $this->query($end)];
    }

    public function testDdlWithoutStructureWritesStillFlushesTheWholeBatch(): void
    {
        $db = new PDO('sqlite:' . $this->store->path);
        foreach (['INSERT', 'UPDATE', 'DELETE'] as $verb) {
            $db->exec("CREATE TRIGGER reject_{$verb} BEFORE {$verb} ON cdc_schema
                BEGIN SELECT RAISE(ABORT, '不应改写表定义'); END");
        }
        $db->exec("CREATE TRIGGER reject_header BEFORE UPDATE OF schema_json ON cdc_checkpoint
            BEGIN SELECT RAISE(ABORT, '不应改写结构头'); END");
        $statements = ['ALTER TABLE t ADD KEY k(id)', 'ALTER TABLE t RENAME INDEX k TO k2',
            'ALTER TABLE t DROP INDEX k2', 'TRUNCATE TABLE t', 'CREATE TABLE IF NOT EXISTS t (n INT)'];
        $events = $this->row(1);
        $expected = [$this->start->position];
        foreach ($statements as $sql) {
            $events[] = $this->query($sql);
            $expected[] = $this->position;
        }
        $delivered = [];
        (new SubscriptionSession(batchSize: 100, intervalMs: 60000))->subscribe(
            $this->start, $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$delivered): void {
                if ($tx->isDdl()) {
                    $event = $tx->getDdlEvents()[0];
                    $change = $event->getSchemaChanges()[0];
                    self::assertSame($change->beforeSchema, $change->afterSchema);
                    $delivered[] = $event->getSql();
                }
            }));
        self::assertSame($statements, $delivered);
        self::assertSame($expected, $this->writes());
        $this->store->close();
        self::assertSame($this->start->tables, $this->store->load()->tables);
        self::assertSame($this->position, $this->store->loadPosition()->position);
    }

    public function testStateShowsOnlyFinishedGroupsAndDoesNotFlush(): void
    {
        $monitor = new SubscriptionMonitor();
        $session = new SubscriptionSession(batchSize: 2, monitor: $monitor);
        $rows = $this->row(1);
        $first = $this->position;
        array_push($rows, ...$this->row(2));
        $second = $this->position;
        $reader = new MysqlCdc(new Config(['sqlitePath' => $this->store->path]));
        $states = [];
        $session->subscribe($this->start, [...$rows, ...$this->row(3)], $this->store,
            new SubscriptionOptions(static function () use (&$states, $monitor, $reader): void {
                $position = $reader->getCheckpointPosition();
                self::assertSame('source', $position->serverUuid);
                self::assertSame($monitor->snapshot()->getDurablePosition()->position, $position->position);
                $states[] = $monitor->snapshot();
            }));
        self::assertNull($states[0]->getLastTransactionTime());
        self::assertNotNull($states[1]->getLastTransactionTime());
        foreach ([$this->start->position, $first, $second] as $i => $pos) {
            self::assertSame(SubscriptionStatus::PROCESSING, $states[$i]->getStatus());
            self::assertSame($pos, $states[$i]->getProcessedPosition()->position);
            self::assertSame($i === 2 ? $second : $this->start->position, $states[$i]->getDurablePosition()->position);
            self::assertSame($i % 2, $states[$i]->getPendingTransactionCount());
        }
        self::assertSame([$this->start->position, $second, $this->position], $this->writes());
    }

    public function testMetricsSeparateBusinessRowsFromDdlAndFilteredGroups(): void
    {
        $monitor = new SubscriptionMonitor();
        $session = new SubscriptionSession(monitor: $monitor, filter: new TableFilter(tables: ['t']));
        $input = [
            $this->query('CREATE TABLE ignore_t (id INT)'),
            $this->query('BEGIN'), ...$this->insert('t', 1), ...$this->insert('t', 2), $this->query('COMMIT'),
            $this->query('BEGIN'), ...$this->insert('ignore_t', 3), $this->query('COMMIT'),
            ...$this->row(4, 'ROLLBACK'),
        ];
        $seen = [];
        $session->subscribe($this->start, $input, $this->store,
            new SubscriptionOptions(static function () use ($monitor, &$seen): void {
                $seen[] = $monitor->snapshot();
            }));
        $seen[] = $monitor->snapshot();
        foreach ([[0, 0, 0], [1, 1, 0], [3, 2, 2], [4, 3, 3]] as $i => $expected) {
            $state = $seen[$i];
            self::assertSame($expected, [$state->getProcessedTransactions(), $state->getDeliveredTransactions(),
                $state->getDeliveredRows()]);
            self::assertSame(0, $state->getSpilledTransactions());
        }
        self::assertSame(123, $seen[3]->getLastSourceTimestamp());
        self::assertNull($seen[3]->getLastTransactionLag());
    }

    public function testBatchAndDisconnectPreserveLastSuccessfulDurations(): void
    {
        $monitor = new SubscriptionMonitor();
        $session = new SubscriptionSession(batchSize: 3, intervalMs: 60000, monitor: $monitor);
        $snapshots = [];
        $session->subscribe($this->start, [...$this->row(1), ...$this->row(2)], $this->store,
            new SubscriptionOptions(static function () use ($monitor, &$snapshots): void {
                $snapshots[] = $monitor->snapshot();
            }));
        self::assertNull($snapshots[0]->getCallbackDuration());
        self::assertIsInt($snapshots[1]->getCallbackDuration());
        self::assertGreaterThanOrEqual(0, $snapshots[1]->getCallbackDuration());
        self::assertNull($snapshots[1]->getCheckpointDuration());
        $duration = $monitor->snapshot()->getCheckpointDuration();
        self::assertIsInt($duration);
        self::assertGreaterThanOrEqual(0, $duration);
        $monitor->disconnected();
        self::assertSame($duration, $monitor->snapshot()->getCheckpointDuration());
        self::assertSame(2, $monitor->snapshot()->getProcessedTransactions());
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testFailedCallbackOrCommitCannotCountAsProcessed(bool $failCommit): void
    {
        $monitor = new SubscriptionMonitor();
        $session = new SubscriptionSession(monitor: $monitor);
        $error = new RuntimeException('回调失败');
        if ($failCommit) {
            $db = new PDO('sqlite:' . $this->store->path);
            $db->exec("CREATE TRIGGER reject BEFORE UPDATE ON cdc_checkpoint BEGIN SELECT RAISE(ABORT,'stop'); END");
        }
        try {
            $session->subscribe($this->start, $this->row(1), $this->store,
                new SubscriptionOptions(static function () use ($error, $failCommit): void {
                    if (!$failCommit) {
                        throw $error;
                    }
                }));
            self::fail('回调或确认应失败');
        } catch (CheckpointException $caught) {
            self::assertTrue($failCommit);
            self::assertSame(CheckpointError::STORAGE_ERROR, $caught->reason);
        } catch (RuntimeException $caught) {
            self::assertSame($error, $caught);
        }
        $state = $monitor->snapshot();
        self::assertNull($state->getCheckpointDuration());
        self::assertSame($failCommit, $state->getCallbackDuration() !== null);
        self::assertSame((int) $failCommit, $state->getDeliveredTransactions());
        self::assertSame((int) $failCommit, $state->getDeliveredRows());
        self::assertSame(0, $state->getProcessedTransactions());
        self::assertNull($state->getLastSourceTimestamp());
        self::assertSame($this->start->position, $state->getDurablePosition()->position);
        self::assertEquals($this->start, $this->store->load());
    }

    public function testThirdCallbackFailureReplaysTheEntireUnconfirmedBatch(): void
    {
        $config = new Config(['checkpointBatchSize' => 3, 'checkpointInterval' => 60000]);
        $events = [...$this->row(1), ...$this->row(2), ...$this->row(3)];
        $p0 = $this->start->position;
        $p3 = $this->position;
        $seen = [];
        $failure = new RuntimeException('第三次交付失败');
        $callback = function (Transaction $tx) use (&$seen, $failure, $p0): void {
            self::assertSame($p0, $this->store->load()->position);
            self::assertSame(1, $tx->getEventCount());
            $seen[] = $tx->getEvents()[0]->getAfter()['id'];
            if (count($seen) === 3) {
                throw $failure;
            }
        };
        try {
            SubscriptionSession::fromConfig($config)->subscribe($this->start, $events, $this->store,
                new SubscriptionOptions($callback));
            self::fail();
        } catch (RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertSame([$p0], $this->writes());
        $resume = (function () use ($events, $p0, $p3) {
            yield from $events;
            // 仍在流内，确认写入由数量触发，而非自然结束触发。
            self::assertSame([$p0, $p3], $this->writes());
        })();
        SubscriptionSession::fromConfig($config)->subscribe($this->store->load(), $resume, $this->store,
            new SubscriptionOptions($callback));
        self::assertSame([1, 2, 3, 1, 2, 3], $seen);
        self::assertSame([$p0, $p3], $this->writes());
    }

    public function testDdlFlushesPriorCallbackWithoutWaitingForBatchSize(): void
    {
        $config = new Config(['checkpointBatchSize' => 100, 'checkpointInterval' => 60000]);
        $seen = [];
        $input = (function () {
            yield from $this->row(1);
            yield $this->query('ALTER TABLE t ADD n INT');
            self::assertSame([$this->start->position, $this->position], $this->writes());
        })();
        SubscriptionSession::fromConfig($config)->subscribe($this->start, $input, $this->store,
            new SubscriptionOptions(function (Transaction $tx) use (&$seen): void {
                self::assertSame($this->start->position, $this->store->load()->position);
                $seen[] = $tx->isDdl();
            }));
        self::assertSame([false, true], $seen);
        self::assertCount(2, $this->store->load()->tables['t']);
    }

    public function testDefaultCommitsAfterEverySuccessfulCallback(): void
    {
        $positions = [$this->start->position];
        $session = new SubscriptionSession();
        $session->subscribe($this->start, [...$this->row(1), ...$this->row(2), ...$this->row(3)], $this->store,
            new SubscriptionOptions(function (Transaction $tx) use (&$positions): bool {
                self::assertSame(end($positions), $this->store->load()->position);
                $positions[] = $tx->getEndPosition();
                return false;
            }));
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
        (new SubscriptionSession(batchSize: 3, intervalMs: 60000))->subscribe($this->start, $events, $this->store,
            new SubscriptionOptions(function (Transaction $tx) use (&$seen, &$previous): bool {
                self::assertNull($previous?->get());
                $previous = WeakReference::create($tx->getEvents()[0]);
                self::assertSame(count($seen) === 1, $tx->isRolledBack());
                $seen[] = $this->store->load()->position;
                return false;
            }));
        self::assertSame([$pos[0], $pos[0], $pos[0], $pos[3], $pos[3], $pos[3], $pos[6]], $seen);
        self::assertSame([$pos[0], $pos[3], $pos[6], $pos[7]], $this->writes());
    }

    public function testDeadlineNeverIncludesPartialTransactionOrHeartbeat(): void
    {
        $session = SubscriptionSession::fromConfig(new Config([
            'checkpointBatchSize' => 100, 'checkpointInterval' => 20,
        ]), stopping: fn() => $this->stopping);
        $first = $this->row(1);
        $end = $this->position;
        $stream = (function () use ($first, $end) {
            yield from $first;
            self::assertSame([$this->start->position], $this->writes());
            yield $this->query('BEGIN');
            usleep(30000);
            yield self::event(EventType::HEARTBEAT, self::FILE, 800);
            self::assertSame($end, $this->store->load()->position);
            self::assertSame([$this->start->position, $end], $this->writes());
            yield self::event(EventType::HEARTBEAT_V2, self::FILE, 900);
            $this->stopping = true;
            yield $this->query('ROLLBACK');
        })();
        $calls = 0;
        $session->subscribe($this->start, $stream, $this->store,
            new SubscriptionOptions(static function () use (&$calls): void {
                ++$calls;
            }));
        self::assertSame(1, $calls);
        self::assertSame([$this->start->position, $end], $this->writes());
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testStopAndFailureHaveDifferentTailRules(bool $fail): void
    {
        $session = new SubscriptionSession(batchSize: 10, stopping: fn() => $this->stopping);
        $stream = (function () {
            yield from $this->row(1);
            yield from $this->row(2);
            self::fail('stop 后不能预读下一笔');
        })();
        try {
            $session->subscribe($this->start, $stream, $this->store,
                new SubscriptionOptions(function (Transaction $tx) use ($fail): void {
                    if ($tx->getEvents()[0]->getAfter()['id'] === 2) {
                        $this->stopping = true;
                        if ($fail) {
                            throw new RuntimeException('拒绝');
                        }
                    }
                }));
            self::assertFalse($fail);
        } catch (RuntimeException $error) {
            self::assertTrue($fail);
            self::assertSame('拒绝', $error->getMessage());
        }
        self::assertSame($fail ? $this->start->position : $this->position, $this->store->load()->position);
    }

    public function testExternalStopOnlySavesCompletedTransactions(): void
    {
        $session = new SubscriptionSession(batchSize: 10, stopping: fn() => $this->stopping);
        $row = $this->row(1);
        $end = $this->position;
        $stream = (function () use ($row) {
            yield from $row;
            yield $this->query('BEGIN');
            $this->stopping = true;
            yield self::event(EventType::HEARTBEAT, self::FILE, 800);
        })();
        $calls = 0;
        $session->subscribe($this->start, $stream, $this->store,
            new SubscriptionOptions(static function () use (&$calls): void {
                ++$calls;
            }));
        self::assertSame(1, $calls);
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
            (new SubscriptionSession(batchSize: 3))->subscribe($this->start, [...$events, ...$tail], $this->store,
                new SubscriptionOptions($record));
            self::fail();
        } catch (RuntimeException $error) {
            self::assertSame('中断', $error->getMessage());
        }
        $this->store->close();
        $saved = $this->store->load();
        self::assertSame($third, $saved->position);
        (new SubscriptionSession(batchSize: 3))->subscribe($saved, $tail, $this->store,
            new SubscriptionOptions($record));
        self::assertSame([1, 2, 3, 4, 5, 4, 5], $seen);
        self::assertSame($this->position, $this->store->load()->position);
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
            (new SubscriptionSession(batchSize: 3))->subscribe($this->start, $events, $this->store,
                new SubscriptionOptions($accept));
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
        }
        self::assertSame([1, 2, 3], $seen);
        self::assertEquals($this->start, $this->store->load());
        $db->exec('DROP TRIGGER reject');
        (new SubscriptionSession(batchSize: 3))->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions($accept));
        self::assertSame([1, 2, 3, 1, 2, 3, 4], $seen);
        self::assertSame([$this->start->position, $third, $this->position], $this->writes());
    }

    private const XA = "X'61',X'',1";

    private function prepare(): array
    {
        return [$this->query('XA START ' . self::XA), ...$this->insert('t', 103),
            $this->query('XA END ' . self::XA), $this->xaPrepare('a')];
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
                (new SubscriptionSession(batchSize: 100))->subscribe($this->start, $stream, $this->store,
                    new SubscriptionOptions($accept));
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
        (new SubscriptionSession(batchSize: 100))->subscribe($this->store->load(), [...$events, ...$tail], $this->store,
            new SubscriptionOptions($accept));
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
            (new SubscriptionSession(batchSize: 10))->subscribe($this->start, $events, $this->store,
                new SubscriptionOptions(static function (Transaction $tx) use (&$callbacks): void {
                    $callbacks[] = $tx->getStatus()->name;
                }, static fn() => $decision === 'throw' ? throw new RuntimeException('拒绝') : $decision === 'skip'));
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

    #[TestWith([false])]
    #[TestWith([true])]
    public function testWaitingHeaderStillFlushesOldFile(bool $empty): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $decoder = new EventDecoder(Checksum::CRC32);
        $format = $decoder->decode(hex2bin($lines[13]));
        $set = $decoder->decode(hex2bin($lines[14]));
        $stream = (function () use ($empty, $format, $set) {
            $events = $empty ? [$this->query()] : $this->row(1);
            yield from $events;
            $end = $this->position;
            yield $this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.2');
            yield $format;
            usleep($empty ? 1020000 : 30000);
            yield self::event(EventType::HEARTBEAT, 'log.2', 999);
            $old = $this->store->load();
            self::assertSame([self::FILE, $end], [$old->file, $old->position]);
            yield $set;
            self::assertSame([$this->start->position, $end, 157], $this->writes());
        })();
        (new SubscriptionSession(batchSize: 10, intervalMs: 20))->subscribe($this->start, $stream, $this->store);
        self::assertSame('log.2', $this->store->load()->file);
    }

    private function gtid(int $number): \EasySwoole\MysqlCdc\Binlog\Event
    {
        return $this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', $number));
    }

    public function testTaggedBatchAndAnonymousGroup(): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/xa84-tagged.hex', FILE_IGNORE_NEW_LINES);
        $stream = (function () use ($lines) {
            foreach ([6, 12] as $i) {
                // 样本原来记录 XA 分支，换成普通行后同步更新带标签组的长度字段。
                $body = substr(hex2bin($lines[$i]), 19);
                $start = $this->position;
                $this->position += 19 + strlen($body);
                $next = $this->position;
                $rows = $this->row($i);
                $original = self::event(EventType::GTID_TAGGED, $body, $next);
                $length = $original->data->transactionLength();
                $offset = strpos($body, "\x10" . pack('v', ($length << 2) | 1));
                self::assertNotFalse($offset);
                $body = substr_replace($body, pack('v', (($this->position - $start) << 2) | 1), $offset + 1, 2);
                yield $gtid = self::event(EventType::GTID_TAGGED, $body, $next);
                yield from $rows;
                self::assertSame($i === 6 ? null : $gtid->data->identifier(), $this->store->load()->lastGtid);
            }
            self::assertStringEndsWith(':order_1:2', $this->store->load()->lastGtid);
            yield $this->nextEvent(EventType::ANONYMOUS_GTID, str_repeat("\0", 25));
            yield from $this->row(3);
        })();
        (new SubscriptionSession(batchSize: 2))->subscribe($this->start, $stream, $this->store);
        self::assertNull($this->store->load()->lastGtid);
    }

    public function testPhysicalGroupGtidSurvivesXaRestoreAndSchemaRefresh(): void
    {
        $groups = [
            100 => $this->prepare(...),
            101 => fn() => $this->row(101),
            102 => fn() => [$this->query('XA COMMIT ' . self::XA)],
            103 => fn() => [$this->query('XA ROLLBACK ' . self::XA)],
            104 => fn() => [$this->query('BEGIN'), $this->query('COMMIT')],
            105 => fn() => [$this->query('ALTER TABLE t ADD INDEX k(id)')],
            106 => fn() => $this->row(106, 'ROLLBACK'),
        ];
        foreach ($groups as $number => $make) {
            $gtid = $this->gtid($number);
            $this->session->subscribe($this->store->load(), [$gtid, ...$make()], $this->store,
                new SubscriptionOptions(null, static fn() => $number === 103));
            $saved = $this->store->load();
            self::assertSame($gtid->data->identifier(), $saved->lastGtid);
            if ($number === 101) {
                $this->store->refreshSchema($saved, $this->start);
                self::assertSame($saved->lastGtid, $this->store->load()->lastGtid);
            }
        }
        self::assertSame([], $this->store->pendingXa());
    }

    public function testFailedSqliteWritePreservesGtidAndPosition(): void
    {
        $this->session->subscribe($this->start, [$this->gtid(1), ...$this->row(1)], $this->store);
        $before = $this->store->load();
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec("CREATE TRIGGER reject AFTER UPDATE ON cdc_checkpoint BEGIN SELECT RAISE(ABORT,'fail'); END");
        try {
            $this->session->subscribe($before, [$this->gtid(2), ...$this->row(2)], $this->store);
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
            self::assertEquals($before, $this->store->load());
        }
    }

    public function testRotationMergesProgressAndResetsBatch(): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $decoder = new EventDecoder(Checksum::CRC32);
        $format = $decoder->decode(hex2bin($lines[13]));
        $set = $decoder->decode(hex2bin($lines[14]));
        $stream = (function () use ($format, $set) {
            yield $gtid = $this->gtid(200);
            yield from $this->row(1);
            yield $this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.2');
            yield $format;
            self::assertSame([$this->start->position], $this->writes());
            yield $set;
            $saved = $this->store->load();
            self::assertSame($gtid->data->identifier(), $saved->lastGtid);
            self::assertSame(['log.2', 157, 123], [$saved->file, $saved->position, $saved->eventTimestamp]);
            $this->position = $saved->position;
            yield from $this->row(2);
            self::assertSame([$this->start->position, 157], $this->writes());
        })();
        (new SubscriptionSession(batchSize: 2))->subscribe($this->start, $stream, $this->store,
            new SubscriptionOptions(static fn() => true));
        self::assertSame([$this->start->position, 157, $this->position], $this->writes());
    }
}
