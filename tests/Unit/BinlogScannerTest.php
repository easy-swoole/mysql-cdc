<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\DdlScope;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidBoundary;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidProbe;
use EasySwoole\MysqlCdc\Binlog\QueryClassifier;
use EasySwoole\MysqlCdc\Binlog\SeekTarget;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\Runtime\BinlogScanner;
use EasySwoole\MysqlCdc\Runtime\GtidLocator;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\Mysqli\Exception\ProtocolException;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;

final class BinlogScannerTest extends SubscriptionTestCase
{
    #[TestWith([4, "04000000"])]
    #[TestWith([0xffffffff, "ffffffff"])]
    public function testUnsignedFileOffset(int $position, string $hex): void
    {
        $command = ReplicationConnection::dumpCommand(self::FILE, $position, 123);
        self::assertSame("\x12" . hex2bin($hex) . pack('vV', 0, 123) . self::FILE, $command);
    }

    #[TestWith([3])]
    #[TestWith([0x100000000])]
    public function testInvalidOffsetCannotBePackedOrSought(int $position): void
    {
        $cdc = new MysqlCdc(new Config(['sqlitePath' => $this->store->path]));
        foreach ([
            fn() => ReplicationConnection::dumpCommand(self::FILE, $position, 123),
            fn() => $cdc->seekToPosition(self::FILE, $position),
        ] as $operation) {
            try {
                $operation();
                self::fail('不能将越界偏移截断为 32 位位置');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::INVALID_POSITION, $error->reason);
            }
        }
        self::assertEquals($this->initial, $cdc->getCheckpoint());
    }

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
        $probe = new GtidProbe($target);
        $set = $this->nextEvent(EventType::PREVIOUS_GTIDS, pack('P', 1) . str_repeat("\xaa", 16) . pack('P*', 1, 1, 2));
        $source = (static function () use ($set) {
            yield $set;
            self::fail('文件头已命中，不应读取正文');
        })();
        self::assertTrue($probe->header($history->trackFrom('new.log', $set->startPosition(), $source)));
        $unknown = $this->nextEvent(EventType::PREVIOUS_GTIDS, "\0");
        $query = $this->query();
        $stream = $history->trackFrom('old.log', $unknown->startPosition(), [$unknown, $query]);
        self::assertSame([$unknown, $query], iterator_to_array($probe->read($stream), false));
        self::assertNull($probe->earlier());
    }

    private const UUID = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';

    private static function gtid(int $sequence, string $length): string
    {
        return "\0" . str_repeat("\xaa", 16) . pack('PCPP', $sequence, 2, 0, 1)
            . str_repeat("\0", 7) . $length;
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testPositionFindsOnlyCompleteGroupHeads(bool $anonymous): void
    {
        $first = $this->query();
        $start = $this->position;
        $length = 19 * 2 + strlen(self::gtid(1, "\0")) + 8;
        $head = $this->nextEvent($anonymous ? EventType::ANONYMOUS_GTID : EventType::GTID,
            self::gtid($anonymous ? 0 : 1, chr($length)));
        $events = [$first, $head, $this->nextEvent(EventType::XID, pack('P', 1))];
        $logs = [['Log_name' => self::FILE, 'File_size' => $this->position]];
        foreach ([$start, $start + 1, $head->nextPosition, $this->position, $this->initial->position - 1] as $pos) {
            try {
                $target = SeekTarget::position(new BinlogPosition(self::FILE, $pos), $this->initial, $logs);
                $prefix = $target->before(new BinlogHistory(), $this->initial, $events);
                self::assertSame([$first], iterator_to_array($prefix, false));
                self::assertSame($start, $pos);
            } catch (CheckpointException $error) {
                self::assertNotSame($start, $pos);
                self::assertSame(CheckpointError::INVALID_POSITION, $error->reason);
            }
        }
        $large = [['Log_name' => self::FILE, 'File_size' => 0x100000100]];
        $target = SeekTarget::position(new BinlogPosition(self::FILE, $start), $this->initial, $large);
        self::assertSame([$first], iterator_to_array($target->before(new BinlogHistory(), $this->initial, $events), false));

        $this->expectException(CheckpointException::class);
        iterator_to_array(SeekTarget::position(new BinlogPosition(self::FILE, $start), $this->initial, $logs)
            ->before(new BinlogHistory(), $this->initial, [$first, $head]), false);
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
        $stream = SeekTarget::located($expected)->before($history, $this->initial, $events);
        self::assertSame([$first], iterator_to_array($stream, false));
    }

    /** S210。前一个文件有完全相同的偏移，不借助下游会话推进历史。 */
    public function testSeekBoundaryUsesTheVerifiedFileAndStopsAtTargetEnd(): void
    {
        $format = (new EventDecoder(Checksum::CRC32))->decode(
            hex2bin(trim(file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex')[13])));
        $first = $this->nextEvent(EventType::IGNORABLE, str_repeat('a', 300 - $this->position - 19));
        $rotate = $this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.2');
        $this->position = $format->nextPosition;
        $last = $this->nextEvent(EventType::IGNORABLE, str_repeat('b', 300 - $this->position - 19));
        $head = $this->nextEvent(EventType::GTID, self::gtid(105, chr(150)));
        $end = $this->query(str_pad('DROP TABLE test.target', 450 - $this->position - 37));
        self::assertSame(450, $end->nextPosition);
        $prefix = [$first, $rotate, $format, $last];
        $raw = (static function () use ($prefix, $head, $end) {
            yield from $prefix;
            yield $head;
            yield $end;
            self::fail('不应预读目标组后的事件');
        })();
        $target = new GtidBoundary('log.2', 300, 450, GtidIdentifier::parse(self::UUID . ':105'));
        self::assertSame($prefix, iterator_to_array(SeekTarget::located($target)->before(new BinlogHistory(), $this->initial, $raw), false));
    }

    public function testSecondReadUsesPhysicalBoundaryWithoutComparingPayload(): void
    {
        $events = $this->group(EventType::XID, pack('P', 11));
        $target = $this->locate($events, $this->position);
        $events[2] = self::event(EventType::XID, pack('P', 12), $this->position);
        $history = new BinlogHistory();
        $prefix = SeekTarget::located($target)->before($history, $this->initial, $events);
        self::assertSame([$events[0]], iterator_to_array($prefix, false));
    }

    #[TestWith(['gtid'])]
    #[TestWith(['length'])]
    #[TestWith(['terminal'])]
    #[TestWith(['gap'])]
    #[TestWith(['truncated'])]
    public function testSecondReadRechecksIdentityLengthAndBoundary(string $fault): void
    {
        $events = $this->group(EventType::XID, pack('P', 11));
        $target = $this->locate($events, $this->position);
        if ($fault === 'gtid') {
            $events[1] = self::event(EventType::GTID, self::gtid(999, substr($events[1]->raw, -1)), $events[1]->nextPosition);
        } elseif ($fault === 'length') {
            $events[1] = self::event(EventType::GTID, self::gtid(105, "\x01"), $events[1]->nextPosition);
        } elseif ($fault === 'terminal') {
            $events[2] = self::event(EventType::IGNORABLE, pack('P', 12), $this->position);
        } elseif ($fault === 'gap') {
            $events[2] = self::event(EventType::IGNORABLE, '', $this->position);
        } else {
            array_pop($events);
        }
        $history = new BinlogHistory();
        try {
            foreach (SeekTarget::located($target)->before($history, $this->initial, $events) as $event) {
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

    /** S212。范围判断只依赖库名和大小写模式，不提供任何表定义。 */
    public function testScopeUsesExplicitDatabaseAndFiltersMixedDrop(): void
    {
        $scope = new DdlScope(new SchemaContext('Other', true));
        self::assertTrue($scope->affectsStructure($this->query('ALTER TABLE OTHER.t ADD n INT')->data, 80413));
        self::assertFalse($scope->affectsStructure($this->query('ALTER TABLE t ADD n INT')->data, 80413));
        $query = $this->query('DROP TABLE t, other.orders, third.x')->data;
        $ddl = QueryClassifier::classify($query, 80413);
        self::assertFalse($ddl->isSingleTable());
        self::assertSame(['orders'], array_column($scope->filter($ddl, $query)->tables, 'name'));
    }

    #[TestWith(['RENAME TABLE t TO other.t'])]
    #[TestWith(['CREATE TABLE t LIKE other.t'])]
    #[TestWith(['ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE other.t'])]
    public function testScopeRejectsCrossDatabaseDependencies(string $sql): void
    {
        $this->expectException(SchemaException::class);
        (new DdlScope(new SchemaContext('test')))->affectsStructure($this->query($sql)->data, 80413);
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testSchemaRejectsBeginAtDeclaredEndOrSnapshot(bool $declared): void
    {
        $body = pack('VVCvv', 1, 0, 4, 0, 0) . "test\0BEGIN";
        $events = $this->group(EventType::QUERY, $body);
        $end = $this->position;
        if ($declared) {
            // GTID 定位只看物理边界，同一输入在结构验证时才判断 QUERY。
            self::assertSame($end, $this->locate($events, $end)->end);
        } else {
            $this->position = $this->initial->position;
            $events = [$this->query('BEGIN')];
            $end = $this->position;
        }
        $events[] = $this->nextEvent(EventType::XID, pack('P', 1));
        $this->expectException($declared ? CheckpointException::class : BootstrapException::class);
        $this->expectExceptionMessage('BEGIN');
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $declared ? $this->position : $end, $events);
    }

    public function testForeignDdlAllowedOnlyBeforeSnapshotWindow(): void
    {
        $ddl = $this->query('ALTER TABLE other.t ADD n INT');
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $ddl->nextPosition, [$ddl]);
        $this->expectException(BootstrapException::class);
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $this->initial->position, [$ddl]);
    }

    public function testSchemaWindowDistinguishesEarlierXaAndConcurrentXa(): void
    {
        $xa = $this->query("XA COMMIT X'61',X'',1");
        $begin = $this->query('BEGIN');
        $xid = $this->nextEvent(EventType::XID, pack('P', 1));
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $xa->nextPosition, [$xa, $begin, $xid]);
        $this->expectException(BootstrapException::class);
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $this->initial->position, [$xa, $begin, $xid]);
    }

    public function testUnknownQueryHasSourcePositionAndCause(): void
    {
        $bad = $this->query('DELETE FROM t');
        try {
            SchemaVerifier::verifySchema($this->initial, [], self::FILE, $bad->nextPosition, [$bad]);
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
            $boundaries = [];
            foreach ($lines as $line) {
                $raw = hex2bin($line);
                $event = $decoder->decode($raw, $mode);
                $boundaries[] = [$event->type, $event->startPosition(), $event->nextPosition];
                if (in_array($event->type, [EventType::QUERY, EventType::TABLE_MAP, EventType::WRITE_ROWS,
                    EventType::ANONYMOUS_GTID], true)) {
                    self::assertSame($mode === DecodeMode::FULL || match ($event->type) {
                        EventType::QUERY => $mode === DecodeMode::SCHEMA,
                        EventType::ANONYMOUS_GTID => $mode !== DecodeMode::HEADER,
                        default => false,
                    }, $event->data !== null);
                }
            }
            $expected ??= $boundaries;
            self::assertSame($expected, $boundaries);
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
