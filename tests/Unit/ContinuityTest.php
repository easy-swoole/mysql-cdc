<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Runtime\BinlogScanner;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;

final class ContinuityTest extends SubscriptionTestCase
{
    protected const DATABASE = 'cdc_test';
    protected const FILE = 'binlog.000002';

    private array $events;

    protected function setUp(): void
    {
        parent::setUp();
        $decoder = new EventDecoder(Checksum::CRC32);
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $this->events = array_map(static fn(string $hex) => $decoder->decode(hex2bin($hex)), $lines);
    }

    public function testWrappedPositionNeverReachesCallbackOrCheckpoint(): void
    {
        $this->position = 0xfffffff0;
        $start = new Checkpoint('source', self::DATABASE, self::FILE, $this->position, [], $this->initial->schemaMetadata, 0);
        $this->store->initialize($start, true);
        $event = $this->query('CREATE TABLE cdc_test.t (id INT)');
        self::assertLessThan($start->position, $event->nextPosition);
        try {
            $this->session->subscribe($start, [$event], $this->store,
                new SubscriptionOptions(static fn() => self::fail('不能交付回绕事件')));
            self::fail('回绕位置应中止消费');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
        }
        self::assertEquals($start, $this->store->load());
    }

    public function testRotationAtMaximumPositionConfirmsNewFileHeader(): void
    {
        $body = pack('P', 4) . 'binlog.000003';
        $this->position = 0xffffffff - Event::HEADER_LENGTH - strlen($body);
        $start = new Checkpoint('source', self::DATABASE, self::FILE, $this->position, [], $this->initial->schemaMetadata, 0);
        $this->store->initialize($start, true);
        $rotate = $this->nextEvent(EventType::ROTATE, $body);
        $this->session->subscribe($start, [$rotate, $this->events[13], $this->events[14]], $this->store);
        $saved = $this->store->loadPosition();
        self::assertSame(['binlog.000003', 157], [$saved->file, $saved->position]);
    }

    #[TestWith(['missing'])]
    #[TestWith(['heartbeat'])]
    #[TestWith(['overlap'])]
    public function testGapCannotBeAcknowledgedAndFullReplayRecovers(string $fault): void
    {
        $complete = array_slice($this->events, 0, 11);
        $events = $complete;
        if ($fault === 'overlap') {
            array_splice($events, 7, 0, [$events[6]]);
        } else {
            array_splice($events, 7, 1, $fault === 'heartbeat'
                ? [self::event(EventType::HEARTBEAT, 'binlog.000002', 649)] : []);
        }
        $seen = [];
        $accept = static function (Transaction $tx) use (&$seen): void {
            $seen[] = [$tx->getEndPosition(), $tx->getEvents()[0]->getType()->name];
        };
        try {
            $this->session->subscribe($this->initial, $events, $this->store, new SubscriptionOptions($accept));
            self::fail('不能越过物理断档');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
            self::assertStringContainsString('预期 605', $error->getMessage());
        }
        self::assertSame([[384, 'DDL']], $seen);
        $this->store->close();
        $start = $this->store->load();
        self::assertSame(384, $start->position);
        self::assertArrayHasKey('probe', $start->tables);
        (new SubscriptionSession())->subscribe($start, array_slice($complete, 4), $this->store,
            new SubscriptionOptions($accept));
        $recovered = $this->store->load();
        self::assertSame([[384, 'DDL'], [680, 'INSERT'], [895, 'DDL']], $seen);
        self::assertSame(895, $recovered->position);
        self::assertSame([], $recovered->tables);

        $this->store->initialize($this->initial, true);
        $expected = $seen;
        $seen = [];
        (new SubscriptionSession())->subscribe($this->initial, $complete, $this->store,
            new SubscriptionOptions($accept));
        self::assertSame($expected, $seen);
        self::assertSame($recovered->lastGtid, $this->store->load()->lastGtid);
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testReadOnlyStreamsStopBeforeGap(bool $rows): void
    {
        unset($this->events[7]);
        $events = (new BinlogHistory())->track($this->initial, $this->events);
        $stream = $rows ? (new SchemaDecoder($this->initial))->decode($events) : $events;
        $seen = [];
        try {
            foreach ($stream as $item) {
                $seen[] = $item;
            }
            self::fail('只读入口也必须拒绝断档');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
        }
        self::assertSame($rows ? [] : array_slice($this->events, 0, 7), $seen);
        self::assertEquals($this->initial, $this->store->load());
    }

    #[TestWith(['BEGIN', 0])]
    #[TestWith(['COMMIT', 0, BinlogException::class])]
    #[TestWith(['ROLLBACK', 0, BinlogException::class])]
    #[TestWith(['BEGIN', 1])]
    #[TestWith(['SAVEPOINT sp', 0, BinlogException::class])]
    #[TestWith(['FLUSH STATUS', 0])]
    #[TestWith(["XA START X'61',X'',1", 0])]
    public function testSnapshotWindowRejectsStandaloneControlsAndNonRowStatements(
        string $sql, int $error, string $expected = BootstrapException::class,
    ): void {
        $format = $this->events[13];
        $start = $this->position = $format->nextPosition;
        $body = pack('VVCvv', 1, 0, 4, $error, 0) . "test\0" . $sql;
        $query = $this->nextEvent(EventType::QUERY, $body);
        $stream = (function () use ($format, $query, $start) {
            yield self::event(EventType::ROTATE, pack('P', $start) . 'binlog.000003', 0, 32);
            yield $format;
            yield $query;
        })();
        $this->expectException($expected);
        $from = new Checkpoint('source', self::DATABASE, 'binlog.000003', $start, [], $this->initial->schemaMetadata, 0);
        SchemaVerifier::verifySchema($from, [], $from->file, $start,
            BinlogScanner::bounded($stream, $from->file, $from->file, $this->position, $start));
    }

    public function testRealRotateMustFollowLastPhysicalEvent(): void
    {
        $this->expectException(CheckpointException::class);
        $this->expectExceptionMessage('实际从 895 开始');
        $this->consume(array_slice($this->events, 11, 3));
    }

    public function testMalformedTargetHeaderCannotConfirmRotation(): void
    {
        $events = array_slice($this->events, 0, 14);
        $body = substr($events[13]->raw, 0, -4);
        $body = substr_replace($body, pack('V', $events[13]->nextPosition + 1), 13, 4);
        $body[17] = chr(ord($body[17]) & 0xfe);
        $events[13] = (new EventDecoder(Checksum::CRC32))->decode($body . pack('V', crc32($body)));
        try {
            $this->session->subscribe($this->initial, $events, $this->store,
                new SubscriptionOptions(static fn(Transaction $tx) => self::assertNotEmpty($tx->getEvents())));
            self::fail('格式描述并非从位置 4 开始');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
            self::assertStringContainsString('预期 4', $error->getMessage());
        }
        self::assertSame('binlog.000002', $this->store->load()->file);
        self::assertSame([384, 680, 895], $this->writes());
    }

    public function testResetNeedsFreshSuccessorEvidenceAfterRestart(): void
    {
        $events = array_slice($this->events, 12, 2);
        $old = ['Log_name' => self::FILE, 'File_size' => $this->initial->position];
        $next = ['Log_name' => 'binlog.000003', 'File_size' => $events[1]->nextPosition];
        SchemaVerifier::verifySchema($this->initial, [$old, $next], $next['Log_name'], $next['File_size'], $events);
        try {
            SchemaVerifier::verifySchema($this->initial, [$old], $next['Log_name'], $next['File_size'], $events);
            self::fail('旧清单不能证明崩溃轮转的连续性');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
        }
    }

    #[TestWith(['stop'])]
    #[TestWith(['adjacent'])]
    #[TestWith(['gap'])]
    public function testSyntheticRotationNeedsContinuousStopOrVerifiedFileEnd(string $mode): void
    {
        $events = array_slice($this->events, 12, 3);
        if ($mode === 'adjacent') {
            $this->session->history->rememberFiles([
                ['Log_name' => 'binlog.000002', 'File_size' => $this->position],
                ['Log_name' => 'binlog.000003', 'File_size' => 157],
            ]);
        } else {
            if ($mode === 'gap') {
                $this->position++;
            }
            array_unshift($events, $this->nextEvent(EventType::STOP, ''));
        }
        try {
            $this->consume($events);
            self::assertNotSame('gap', $mode);
            self::assertSame('binlog.000003', $this->store->load()->file);
            self::assertSame([157], $this->writes());
        } catch (CheckpointException $error) {
            self::assertSame('gap', $mode);
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
            self::assertEquals($this->initial, $this->store->load());
        }
    }

    public function testFormatInUseFlagDoesNotChangeCrc(): void
    {
        $raw = $this->events[13]->raw;
        $raw[17] = chr(ord($raw[17]) ^ 1);
        $other = (new EventDecoder(Checksum::CRC32))->decode($raw);
        $history = new BinlogHistory();
        $prefix = array_slice($this->events, 0, 13);
        iterator_to_array($history->track($this->initial, [...$prefix, $other]));
        self::assertSame($this->events[13]->checksum, $other->checksum);
        self::assertSame('binlog.000003', $history->file);
    }

    public function testMissingSetDoesNotAbsorbFirstTransaction(): void
    {
        $this->position = $this->events[13]->nextPosition;
        $first = $this->query('CREATE TABLE cdc_test.first_row (id INT)');
        $events = [$this->nextStop(), $this->events[12], $this->events[13], $first];
        try {
            $this->session->subscribe($this->initial, $events, $this->store,
                new SubscriptionOptions(static function (): void {
                    throw new \RuntimeException('拒绝第一笔');
                }));
            self::fail();
        } catch (\RuntimeException $error) {
            self::assertSame('拒绝第一笔', $error->getMessage());
        }
        $saved = $this->store->load();
        self::assertSame(126, $saved->position);
        self::assertSame([], $saved->tables);
        (new SubscriptionSession())->subscribe($saved, [$first], $this->store,
            new SubscriptionOptions(static fn() => true));
        self::assertArrayHasKey('first_row', $this->store->load()->tables);
    }

    private function nextStop(): \EasySwoole\MysqlCdc\Binlog\Event
    {
        return self::event(EventType::STOP, '', $this->initial->position + 19);
    }

    public function testPrematureEofIsNotEvidenceOfDisconnect(): void
    {
        $stream = (function () {
            yield $this->events[12];
            yield $this->events[13];
        })();
        try {
            iterator_to_array(BinlogScanner::bounded($stream, 'binlog.000003', 'binlog.000003', 157));
            self::fail();
        } catch (CheckpointException $e) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $e->reason);
            self::assertStringContainsString('157', $e->getMessage());
            self::assertStringContainsString('126', $e->getMessage());
        }
    }

    public function testContinuousRotationsKeepLastCompletedHeader(): void
    {
        $rotate = self::event(EventType::ROTATE, pack('P', 4) . 'binlog.000004', 126 + 19 + 8 + 13);
        $this->consume([$this->nextStop(), $this->events[12], $this->events[13], $rotate,
            $this->events[13], $this->events[15]]);
        self::assertSame([126], $this->writes());
        self::assertSame('binlog.000003', $this->store->load()->file);
    }

    public function testRestartAfterSetCountsHeaderOnlyOnce(): void
    {
        $accept = static fn(Transaction $tx) => self::assertNotEmpty($tx->getEvents());
        $this->session->subscribe($this->initial, array_slice($this->events, 0, 15), $this->store,
            new SubscriptionOptions($accept));
        $start = $this->store->load();
        self::assertSame(157, $start->position);
        $rotate = self::event(EventType::ROTATE, pack('P', 157) . $start->file, 0, 32);
        $first = self::event(EventType::IGNORABLE, '', 176);
        $events = [$rotate, $this->events[13], $this->events[15], $first];
        $history = new BinlogHistory();
        self::assertSame($events, iterator_to_array($history->track($start, $events), false));
        foreach ($history->verified($start, $events) as $boundary => $event) {
            self::assertNull($boundary);
        }
    }

    #[TestWith([true, 157])]
    #[TestWith([false, 126])]
    public function testHeaderBoundaryBelongsToCurrentEvent(bool $set, int $end): void
    {
        $history = new BinlogHistory();
        $history->start(self::FILE, $this->position);
        foreach ([$this->nextStop(), $this->events[12], $this->events[13], $this->events[15]] as $event) {
            self::assertNull($history->accept($event));
        }
        $first = $set ? $this->events[14] : self::event(EventType::IGNORABLE, '', 145);
        $boundary = $history->accept($first);
        self::assertSame(['binlog.000003', $end], [$boundary->file, $boundary->position]);
        self::assertNull($history->accept($this->events[15]));
    }
}
