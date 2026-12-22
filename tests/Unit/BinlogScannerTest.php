<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\BinlogScanner;
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\GtidBoundary;
use EasySwoole\MysqlCdc\Binlog\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\GtidLocator;
use EasySwoole\MysqlCdc\Binlog\GtidProbe;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Bootstrap;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\Mysqli\Exception\ProtocolException;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;

final class BinlogScannerTest extends SubscriptionTestCase
{
    public function testEarlyRotationNeverReachesConsumer(): void
    {
        $rotate = $this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.2');
        $source = (static function () use ($rotate) {
            yield $rotate;
            self::fail('不能读取后继文件');
        })();
        self::assertSame([$rotate], iterator_to_array(
            BinlogScanner::bounded([$rotate], self::FILE, self::FILE, $rotate->nextPosition), false));
        try {
            foreach (BinlogScanner::bounded($source, self::FILE, self::FILE, $rotate->nextPosition + 1) as $event) {
                self::fail('不能交出越界轮转');
            }
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
        }
    }

    #[TestWith(['valid'])]
    #[TestWith(['different'])]
    #[TestWith(['middle'])]
    public function testProbeVerifiesExactlyAtCheckpoint(string $case): void
    {
        $head = $this->nextEvent(EventType::PREVIOUS_GTIDS, pack('P', 0));
        $query = $this->query();
        $digest = BinlogHistory::extend($this->initial->historyDigest, $head);
        $from = new Checkpoint('source', 'test', self::FILE, $head->nextPosition + (int) ($case === 'middle'),
            [], [], 0, historyDigest: $case === 'different' ? str_repeat('0', 64) : $digest);
        $probe = new GtidProbe(GtidIdentifier::parse(self::UUID . ':1'), $from);
        $history = new BinlogHistory();
        try {
            iterator_to_array($probe->read($history->track($this->initial, [$head, $query]), $history));
            self::assertSame('valid', $case);
            self::assertTrue($probe->verified());
            self::assertFalse($probe->earlier());
            self::assertNotSame($digest, $history->digest);
        } catch (CheckpointException $error) {
            self::assertNotSame('valid', $case);
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
        }
    }

    public function testBinarySearchMatchesEveryPossibleTransition(): void
    {
        // 最新文件头已命中，目标位于 0..98 或早于整个保留范围。
        for ($candidate = -1; $candidate < 99; ++$candidate) {
            $calls = 0;
            $found = GtidLocator::candidate(0, 99, static function (int $i) use ($candidate, &$calls): bool {
                ++$calls;
                return $i > $candidate;
            });
            self::assertSame($candidate, $found);
            self::assertLessThanOrEqual(7, $calls);
        }
        self::assertSame(49, GtidLocator::candidate(50, 99, static fn(int $i) => true));
        self::assertNull(GtidLocator::candidate(0, 99, static fn(int $i) => $i === 49 ? true : null));
    }

    public function testHeaderProbeStopsBeforeBusinessRowsAndResetsPerFile(): void
    {
        $history = new BinlogHistory();
        $target = GtidIdentifier::parse(self::UUID . ':1');
        $probe = new GtidProbe($target, $this->initial);
        $set = $this->nextEvent(EventType::PREVIOUS_GTIDS, pack('P', 1) . str_repeat("\xaa", 16) . pack('P*', 1, 1, 2));
        $source = (static function () use ($set) {
            yield $set;
            self::fail('文件头已命中，不应读取正文');
        })();
        self::assertTrue($probe->header($history->trackFrom('new.log', $set->startPosition(), 'x', $source), $history));
        self::assertFalse($probe->verified());
        $unknown = $this->nextEvent(EventType::PREVIOUS_GTIDS, "\0");
        $query = $this->query();
        $stream = $history->trackFrom('old.log', $unknown->startPosition(), 'x', [$unknown, $query]);
        self::assertSame([$unknown, $query], iterator_to_array($probe->read($stream, $history), false));
        self::assertNull($probe->earlier());
    }

    private const UUID = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';

    private static function gtid(int $sequence, string $length): string
    {
        return "\0" . str_repeat("\xaa", 16) . pack('PCPP', $sequence, 2, 0, 1)
            . str_repeat("\0", 7) . $length;
    }

    private function locate(array $events, int $limit): ?GtidBoundary
    {
        $history = new BinlogHistory();
        $bounded = BinlogScanner::bounded($events, self::FILE, self::FILE, $limit);
        return GtidLocator::find($history->track($this->initial, $bounded), $history,
            GtidIdentifier::parse(self::UUID . ':105'), $limit);
    }

    private function group(EventType $type, string $body): array
    {
        $first = $this->query();
        $length = 2 * Event::HEADER_LENGTH + strlen(self::gtid(105, "\0")) + strlen($body);
        $gtid = $this->nextEvent(EventType::GTID, self::gtid(105, chr($length)));
        return [$first, $gtid, $this->nextEvent($type, $body)];
    }

    #[TestWith([EventType::STOP, ''])]
    #[TestWith([EventType::ROTATE, "\4\0\0\0\0\0\0\0log.2"])]
    #[TestWith([EventType::GTID, ''])]
    #[TestWith([EventType::TABLE_MAP, ''])]
    #[TestWith([EventType::WRITE_ROWS, ''])]
    public function testInvalidTerminalEvenAtExactEnd(EventType $type, string $body): void
    {
        if ($type === EventType::GTID) {
            $body = self::gtid(106, "\x70");
        } elseif ($type === EventType::TABLE_MAP || $type === EventType::WRITE_ROWS) {
            $sample = $this->insert('t', 1);
            $body = substr($sample[$type === EventType::TABLE_MAP ? 0 : 1]->raw, Event::HEADER_LENGTH);
            $this->position = $this->initial->position;
        }
        $events = $this->group($type, $body);
        $this->expectException(CheckpointException::class);
        try {
            $this->locate($events, $this->position);
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
            throw $error;
        }
    }

    public function testEarlyXidCannotBeExtendedToAnotherTransaction(): void
    {
        $prefix = $this->query();
        $length = 3 * Event::HEADER_LENGTH + strlen(self::gtid(105, "\0")) + 16;
        $gtid = $this->nextEvent(EventType::GTID, self::gtid(105, chr($length)));
        $first = $this->nextEvent(EventType::XID, pack('P', 1));
        $last = $this->nextEvent(EventType::XID, pack('P', 2));
        $this->expectException(CheckpointException::class);
        $this->locate([$prefix, $gtid, $first, $last], $this->position);
    }

    public function testIntermediateQueryDoesNotEndMixedGroup(): void
    {
        $prefix = $this->query();
        $body = pack('VVCvv', 1, 0, 4, 0, 0) . "test\0CREATE TABLE t AS SELECT 1";
        $length = 3 * Event::HEADER_LENGTH + strlen(self::gtid(105, "\0")) + strlen($body) + 8;
        $gtid = $this->nextEvent(EventType::GTID, self::gtid(105, chr($length)));
        $query = $this->nextEvent(EventType::QUERY, $body);
        $last = $this->nextEvent(EventType::XID, pack('P', 3));
        $events = (static function () use ($prefix, $gtid, $query, $last) {
            yield from [$prefix, $gtid, $query, $last];
            self::fail('不应读取 E 之后的事件');
        })();
        $history = new BinlogHistory();
        $boundary = GtidLocator::find($history->track($this->initial, $events), $history,
            GtidIdentifier::parse(self::UUID . ':105'), $this->position);
        self::assertSame($last->nextPosition, $boundary->end);
    }

    #[TestWith(['eof'])]
    #[TestWith(['overshoot'])]
    #[TestWith(['outside'])]
    public function testTruncatedAndOutsideWindow(string $fault): void
    {
        $events = $this->group(EventType::XID, pack('P', 11));
        $limit = $this->position;
        if ($fault === 'eof') {
            array_pop($events);
        } elseif ($fault === 'overshoot') {
            $events[2] = self::event(EventType::ROWS_QUERY, "\0" . str_repeat('a', 8), ++$limit);
        } else {
            --$limit;
        }
        try {
            $this->locate($events, $limit);
            self::fail('不能发布不完整的组');
        } catch (CheckpointException $error) {
            self::assertSame($fault === 'outside' ? CheckpointError::INVALID_POSITION : CheckpointError::HISTORY_MISMATCH,
                $error->reason);
        }
    }

    #[TestWith([EventType::XID, "\1\0\0\0\0\0\0\0"])]
    #[TestWith([EventType::QUERY, "\0\0\0\0\0\0\0\0\4\0\0\0\0test\0TRUNCATE TABLE t"])]
    #[TestWith([EventType::XA_PREPARE, "\0\1\0\0\0\1\0\0\0\0\0\0\0a"])]
    public function testHeartbeatsNeverReachPhysicalBoundary(EventType $type, string $body): void
    {
        [$first, $gtid, $last] = $this->group($type, $body);
        $expected = $this->locate([$first, $gtid, $last], $this->position);
        $events = [$first, $gtid, self::event(EventType::HEARTBEAT, self::FILE, $this->position),
            self::event(EventType::HEARTBEAT, self::FILE, $this->position + 300), $last];
        self::assertEquals($expected, $this->locate($events, $this->position));
        self::assertSame($first->nextPosition, $expected->start);
        self::assertSame($last->nextPosition, $expected->end);
        $history = new BinlogHistory();
        $stream = $history->track($this->initial, $expected->before($events, $history));
        self::assertSame([$first], iterator_to_array($stream, false));
        self::assertSame($expected->beforeDigest, $history->digest);
    }

    #[TestWith(['gtid'])]
    #[TestWith(['payload'])]
    #[TestWith(['truncated'])]
    public function testSecondReadMustMatchEvenIfPrefixIdentical(string $fault): void
    {
        $events = $this->group(EventType::XID, pack('P', 11));
        $target = $this->locate($events, $this->position);
        if ($fault === 'gtid') {
            $events[1] = self::event(EventType::GTID, self::gtid(999, substr($events[1]->raw, -1)), $events[1]->nextPosition);
        } elseif ($fault === 'payload') {
            $events[2] = self::event(EventType::XID, pack('P', 12), $this->position);
        } else {
            array_pop($events);
        }
        $history = new BinlogHistory();
        try {
            foreach ($history->track($this->initial, $target->before($events, $history)) as $event) {
                self::assertSame($events[0], $event);
            }
            self::fail('不能接受被替换的目标');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
        }
    }

    #[TestWith(["\xfc\1"])]
    #[TestWith(["\xfd\1\2"])]
    #[TestWith(["\xfe\1\2\3"])]
    #[TestWith(["\xff"])]
    public function testTruncatedLengthKeepsCause(string $field): void
    {
        $gtid = $this->nextEvent(EventType::GTID, self::gtid(1, $field))->data;
        try {
            $gtid->transactionLength();
            self::fail('长度编码损坏');
        } catch (BinlogException $error) {
            self::assertInstanceOf(ProtocolException::class, $error->getPrevious());
        }
    }

    public function testAbsentOverflowAndTwoTimestamps(): void
    {
        self::assertNull($this->nextEvent(EventType::GTID, self::gtid(1, ''))->data->transactionLength());
        $body = substr(self::gtid(1, ''), 0, -1) . "\x80" . str_repeat("\0", 7) . "\xfc\0\2";
        self::assertSame(512, $this->nextEvent(EventType::GTID, $body)->data->transactionLength());
        $this->expectException(BinlogException::class);
        $this->nextEvent(EventType::GTID, self::gtid(1, str_repeat("\xfe", 9)))->data->transactionLength();
    }

    public function testIdentifierRequiresWholePositiveSequence(): void
    {
        $u = self::UUID;
        self::assertSame("{$u}:blue:10", (string) GtidIdentifier::parse(strtoupper("{$u}:Blue:10")));
        foreach (['', 'invalid:10', "{$u}:10abc", "{$u}:1red:10", "{$u}:0", "{$u}:9223372036854775807"] as $value) {
            try {
                GtidIdentifier::parse($value);
                self::fail($value);
            } catch (InvalidArgumentException $error) {
                self::assertStringContainsString('GTID', $error->getMessage());
            }
        }
    }

    public function testSchemaWindowDistinguishesEarlierXaAndConcurrentXa(): void
    {
        $xa = $this->query("XA COMMIT X'61',X'',1");
        $begin = $this->query('BEGIN');
        Bootstrap::verifySchema($this->initial, [], self::FILE, $xa->nextPosition, [$xa, $begin]);
        $this->expectException(BootstrapException::class);
        Bootstrap::verifySchema($this->initial, [], self::FILE, $this->initial->position, [$xa, $begin]);
    }

    public function testUnknownQueryHasSourcePositionAndCause(): void
    {
        $bad = $this->query('DELETE FROM t');
        try {
            Bootstrap::verifySchema($this->initial, [], self::FILE, $bad->nextPosition, [$bad]);
            self::fail();
        } catch (BootstrapException $error) {
            self::assertStringContainsString(self::FILE . ':' . $bad->nextPosition, $error->getMessage());
            self::assertInstanceOf(SchemaException::class, $error->getPrevious());
        }
    }

    public function testSameHistoryAcrossModes(): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $expected = null;
        foreach (DecodeMode::cases() as $mode) {
            $decoder = new EventDecoder(Checksum::CRC32);
            $digest = null;
            foreach ($lines as $line) {
                $raw = hex2bin($line);
                $event = $decoder->decode($raw, $mode);
                $digest = BinlogHistory::extend($digest, $event);
                if (in_array($event->type, [EventType::QUERY, EventType::TABLE_MAP, EventType::WRITE_ROWS,
                    EventType::ANONYMOUS_GTID], true)) {
                    self::assertSame($mode === DecodeMode::FULL || match ($event->type) {
                        EventType::QUERY => $mode === DecodeMode::SCHEMA,
                        EventType::ANONYMOUS_GTID => $mode === DecodeMode::GTID,
                        default => false,
                    }, $event->data !== null);
                }
            }
            $expected ??= $digest;
            self::assertSame($expected, $digest);
            foreach ([substr($raw, 0, -1), substr($raw, 0, -1) . ($raw[-1] ^ "\1")] as $bad) {
                try {
                    $decoder->decode($bad, $mode);
                    self::fail();
                } catch (BinlogException $error) {
                    self::assertNotEmpty($error->getMessage());
                }
            }
        }
    }
}
