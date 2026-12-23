<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\GtidBaseline;
use EasySwoole\MysqlCdc\Binlog\GtidHandoff;
use EasySwoole\MysqlCdc\Binlog\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\GtidSet;
use EasySwoole\MysqlCdc\Binlog\PreviousGtids;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use RuntimeException;

final class GtidRecoveryTest extends SubscriptionTestCase
{
    private const A = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';

    private function header(string $set): Event
    {
        return $this->nextEvent(EventType::PREVIOUS_GTIDS, PreviousGtids::encode(GtidSet::parse($set)));
    }

    private function gtid(int $n, ?int $length = null): Event
    {
        $body = "\0" . str_repeat("\xaa", 16) . pack('P', $n);
        if ($length !== null) {
            $body .= pack('CPP', 2, 0, 1) . str_repeat("\0", 7) . chr($length);
        }
        return $this->nextEvent($n ? EventType::GTID : EventType::ANONYMOUS_GTID, $body);
    }

    public function testBaselineTracksExactTargetAndKeepsHoles(): void
    {
        $a = self::A;
        $baseline = new GtidBaseline();
        $baseline->scan([$this->header('')], self::FILE, $this->position);
        self::assertSame('', $baseline->value());
        $events = [$this->header("$a:1-95:97-98"), $this->gtid(99, 96),
            $this->nextEvent(EventType::XID, pack('P', 1))];
        $end = $this->position;
        $events[] = $this->gtid(100, 96);
        $events[] = $this->nextEvent(EventType::XID, pack('P', 2));
        $boundary = $baseline->scan($events, self::FILE, $this->position, GtidIdentifier::parse("$a:99"));
        self::assertSame($end, $boundary->end);
        self::assertSame("$a:1-95:97-99", $baseline->value());
        $baseline->scan($events, self::FILE, $this->position);
        self::assertSame("$a:1-95:97-100", $baseline->value());
    }

    public function testBaselineRequiresHeaderAndWholeIdentifiedGroups(): void
    {
        $header = $this->header('');
        foreach ([[$this->gtid(1)], [$header, $this->gtid(0)], [$header, $this->gtid(1)],
            [$header, $this->gtid(1, 96)], [$header, $this->gtid(1, 97), $this->nextEvent(EventType::XID, pack('P', 1))],
            [$this->header(self::A . ':1'), $this->gtid(1, 96)]] as $events) {
            try {
                (new GtidBaseline())->scan($events, self::FILE, end($events)->nextPosition + 10);
                self::fail('无法证明基线时必须停止');
            } catch (BinlogException|CheckpointException $e) {
                self::assertNotSame('', $e->getMessage());
            }
        }
    }

    private function start(string $uuid, string $set, ?Checkpoint $schema = null): Checkpoint
    {
        $schema ??= $this->initial;
        return new Checkpoint($uuid, self::DATABASE, self::FILE, $this->position, $schema->tables,
            $schema->schemaMetadata, 0, gtidSet: $set, sourceAddress: ['host' => $uuid, 'port' => 3306]);
    }

    public function testHeaderAndGroupMustAgreeBeforeDelivery(): void
    {
        $start = $this->start('a', self::A . ':1');
        $this->store->initialize($start, true);
        foreach (['anonymous', 'duplicate', 'length', 'missing', 'gap'] as $case) {
            $this->position = $start->position;
            $ddl = 'CREATE TABLE t (id INT)';
            $events = match ($case) {
                'anonymous' => [$this->gtid(0)],
                'duplicate' => [$this->gtid(1)],
                'length' => [$this->gtid(2, 100), $this->query($ddl)],
                'missing' => [$this->query($ddl)],
                'gap' => [$this->header(self::A . ':1-2')],
            };
            try {
                $this->session->run($start, $events, $this->store, static fn() => self::fail('不应交付'));
                self::fail($case);
            } catch (CheckpointException $e) {
                self::assertSame(CheckpointError::HISTORY_MISMATCH, $e->reason);
            }
            self::assertEquals($start, $this->store->load());
        }
    }

    public function testUnflushedBatchIsReplayedOnANewSource(): void
    {
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $start = $this->start('a', '', $this->store->load());
        $this->store->initialize($start, true);
        $seen = [];
        $callback = static function (Transaction $tx) use (&$seen): void {
            $seen[] = $tx->getEvents()[0]->getAfter()['id'];
        };
        $stream = function (int $first, int $last): \Generator {
            for ($id = $first; $id <= $last; ++$id) {
                yield $this->gtid($id);
                yield $this->query('BEGIN');
                yield from $this->insert('t', $id);
                yield $this->query('COMMIT');
            }
            if ($last === 5) {
                yield $this->gtid(6);
                yield $this->query('BEGIN');
                throw new RuntimeException('断开');
            }
        };
        try {
            (new SubscriptionSession(batchSize: 3, intervalMs: 60000))->run($start, $stream(1, 5), $this->store, $callback);
            self::fail('未模拟中断');
        } catch (RuntimeException $e) {
            self::assertSame('断开', $e->getMessage());
        }
        $this->store->close();
        $old = $this->store->load();
        self::assertSame(self::A . ':1-3', $old->gtidSet);
        self::assertSame('a', $old->serverUuid);
        $this->position = 900;
        $candidate = $this->start('b', $old->gtidSet, $old);
        (new SubscriptionSession(batchSize: 3))->run($candidate, $stream(4, 6), $this->store, $callback, durable: $old);
        $this->store->close();
        $new = $this->store->load();
        self::assertSame([1, 2, 3, 4, 5, 4, 5, 6], $seen);
        self::assertSame(self::A . ':1-6', $new->gtidSet);
        self::assertSame('b', $new->serverUuid);
        self::assertSame($candidate->sourceAddress, $new->sourceAddress);
        self::assertSame($this->position, $new->position);
    }

    public function testHandoffOnlyPermitsAnInitialGapAndAcknowledgesViewAtCommit(): void
    {
        $old = $this->start('a', self::A . ':1-100');
        $this->store->initialize($old, true);
        $this->position = 4;
        $rotate = self::event(EventType::ROTATE, pack('P', 4) . 'log.2', 0, 32);
        $description = hex2bin(trim(file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex')[13]));
        $format = $this->nextEvent(EventType::FORMAT_DESCRIPTION, substr($description, Event::HEADER_LENGTH, -5)
            . str_repeat("\0", 5));
        $previous = $this->header(self::A . ':1-5');
        $this->position = 900;
        $group = [$this->gtid(101), $this->query('BEGIN'), $this->nextEvent(EventType::VIEW_CHANGE, 'view')];
        $commit = $this->query('COMMIT');
        $address = ['host' => 'b', 'port' => 3306];
        $deliver = function (array $body) use ($old, $rotate, $format, $previous, $address): void {
            $session = new SubscriptionSession();
            $stream = (static function () use ($rotate, $format, $previous, $body): \Generator {
                yield $rotate;
                yield $format;
                yield $previous;
                yield from $body;
            })();
            foreach (GtidHandoff::open($old, 'b', GtidSet::parse($old->gtidSet), $stream, $session, $address)
                as [$snapshot, $events, $durable]) {
                self::assertSame(900, $snapshot->checkpoint->position);
                $session->run($snapshot, $events, $this->store, static fn() => self::fail('视图变更不能交付'),
                    durable: $durable);
            }
        };
        $this->position = 900;
        $duplicate = $this->gtid(100);
        ++$this->position;
        foreach ([[$duplicate], [$group[0], $this->query('BEGIN')], $group] as $bad) {
            try {
                $deliver($bad);
                self::fail('缺失边界或重复组应停止');
            } catch (BinlogException|CheckpointException $e) {
                self::assertEquals($old, $this->store->load());
            }
        }
        $deliver([...$group, $commit]);
        self::assertSame($commit->nextPosition, $this->store->load()->position);
        self::assertSame(self::A . ':1-101', $this->store->load()->gtidSet);
        self::assertSame('log.2', $this->store->load()->file);
    }

    public function testStorageFailurePreservesOriginalAddressSetAndSchema(): void
    {
        $old = $this->start('a', '');
        $this->store->initialize($old, true);
        $this->position = 900;
        $candidate = $this->start('b', '');
        (new PDO('sqlite:' . $this->store->path))->exec("CREATE TRIGGER block BEFORE UPDATE ON cdc_checkpoint
            BEGIN SELECT RAISE(ABORT, '拒绝首次换源提交'); END");
        try {
            $this->session->run($candidate, [$this->gtid(1), $this->query('CREATE TABLE t (id INT)')],
                $this->store, null, durable: $old);
            self::fail('未模拟存储中断');
        } catch (CheckpointException $e) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $e->reason);
        }
        $this->store->close();
        self::assertEquals($old, $this->store->load());
    }
}
