<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidBaseline;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidBoundary;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidHandoff;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\Binlog\Gtid\PreviousGtids;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\CheckpointProgress;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Runtime\StreamStart;
use EasySwoole\MysqlCdc\Runtime\SubscriptionMonitor;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionRetry;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSources;
use EasySwoole\MysqlCdc\SourceChangedEvent;
use EasySwoole\MysqlCdc\SourceChangeType;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\SubscriptionStatus;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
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

    #[TestWith([0])]
    #[TestWith([1])]
    public function testPhysicalGroupEndAtUnsignedBoundary(int $over): void
    {
        // GTID（含单字节组长）、BEGIN 和 XID 三个物理事件。
        $length = strlen($this->gtid(1, 1)->raw) + strlen($this->query('BEGIN')->raw) + Event::HEADER_LENGTH + 8;
        $this->position = 0xffffffff - $length + $over;
        $start = new Checkpoint('source', self::DATABASE, self::FILE, $this->position, [], $this->initial->schemaMetadata, 0);
        $this->store->initialize($start, true);
        $head = $this->gtid(1, $length);
        $begin = $this->query('BEGIN');
        $end = $this->nextEvent(EventType::XID, pack('P', 1));
        self::assertSame(0xffffffff + $over, $this->position);
        $scan = static fn() => GtidBoundary::begin($head, self::FILE, 0x100000100, GtidIdentifier::fromGtid($head->data));
        if ($over === 0) {
            self::assertSame(0xffffffff, $scan()->end);
            $this->session->subscribe($start, [$head, $begin, $end], $this->store);
            self::assertSame(0xffffffff, $this->store->loadPosition()->position);
            return;
        }
        $limited = SubscriptionSession::fromConfig(new Config(['maxTransactionBytes' => 1]));
        foreach ([$scan, fn() => $this->session->subscribe($start, [$head], $this->store),
            fn() => $limited->subscribe($start, [$head], $this->store)] as $operation) {
            try {
                $operation();
                self::fail('已知超限长度应在组头停止');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
                self::assertStringContainsString('事务物理长度超出位置范围', $error->getMessage());
            }
        }
        self::assertEquals($start, $this->store->load());
    }

    public function testDecodedIdentifiersMatchTextWithoutMergingTags(): void
    {
        $plain = $this->gtid(7)->data;
        // MySQL serialization，UUID 的每个 aa 字节用两个字节表示，编号 7 使用 ZigZag。
        $fields = "\0\0\2" . str_repeat("\xa9\2", 16) . "\4\x1c\6\x08Blue"
            . "\x08\0\x0a\0\x0c\0\x10\x70\x12\0";
        $tagged = $this->nextEvent(EventType::GTID_TAGGED, "\2" . chr((strlen($fields) + 3) * 2) . "\0" . $fields)->data;
        $set = new GtidSet();
        foreach ([$plain, $tagged] as $data) {
            $id = GtidIdentifier::fromGtid($data);
            self::assertEquals(GtidIdentifier::parse($data->identifier()), $id);
            $set->add($id);
        }
        self::assertSame(self::A . ':7,' . self::A . ':blue:7', (string) $set);
    }

    private function largeCheckpoint(): Checkpoint
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (n INT)')], $this->store);
        $one = $this->store->load();
        $names = array_map(static fn(int $i) => "t$i", range(1, 5000));
        $metadata = $one->schemaMetadata;
        $metadata['tables'] = array_fill_keys($names, $metadata['tables']['t']);
        $text = self::A . ':' . implode(':', range(1, 19999, 2)) . ',' . self::A . ':blue:1-2';
        return new Checkpoint('a', 'test', 'old', 500,
            array_fill_keys($names, $one->tables['t']), $metadata, 0,
            gtidSet: $text, sourceAddress: ['host' => 'a', 'port' => 3306]);
    }

    public function testPositionDoesNotRequireSchemaOrGtidIntervals(): void
    {
        $checkpoint = $this->largeCheckpoint();
        $this->store->initialize($checkpoint, true);
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec('DROP TABLE cdc_schema');
        $db->exec("UPDATE cdc_checkpoint SET gtid_set='invalid'");
        self::assertEquals(BinlogPosition::from($checkpoint), $this->store->loadPosition());
    }

    /** S212。采集前的外库 DDL 可通过，相关 DDL 直接拒绝，不演进快照。 */
    public function testResetRangeWithFiveThousandTables(): void
    {
        $from = $this->largeCheckpoint();
        $this->position = $from->position;
        $other = $this->query('ALTER TABLE other.t1 ADD n INT');
        SchemaVerifier::verifySchema($from, [], $from->file, $this->position, [$other]);
        $local = $this->query('ALTER TABLE t1 RENAME COLUMN n TO amount');
        $this->expectException(BootstrapException::class);
        $this->expectExceptionMessage('目标 GTID 之后存在相关 DDL');
        SchemaVerifier::verifySchema($from, [], $from->file, $this->position, [$other, $local]);
    }

    /** S198、S199。表定义对象共享，库表映射和集合增量各自隔离。 */
    public function testHandoffReusesFiveThousandTablesAndIsolatesTenThousandIntervals(): void
    {
        $checkpoint = $this->largeCheckpoint();
        $text = $checkpoint->gtidSet;
        $snapshot = StartupSnapshot::from($checkpoint);
        $next = $snapshot->withPosition(new BinlogPosition('new', 900, 'b'),
            ['host' => 'b', 'port' => 3306]);
        $old = $snapshot->repository();
        $work = $next->repository();
        $tables = $work->tables('test');
        self::assertCount(5000, $tables);
        self::assertSame($old->tables('test'), $tables);
        $work->apply('test', 'ALTER TABLE t1 RENAME COLUMN n TO amount');
        self::assertSame(['amount'], $work->getTable('test', 't1')->getColumnNames());
        self::assertSame(['n'], $old->getTable('test', 't1')->getColumnNames());
        self::assertSame(['n'], $next->repository()->getTable('test', 't1')->getColumnNames());
        $set = $next->gtidSet();
        $before = PreviousGtids::encode($set);
        $set->add(GtidIdentifier::parse(self::A . ':2'));
        self::assertNotSame($text, (string) $set);
        self::assertSame($text, (string) $snapshot->gtidSet());
        self::assertSame($before, PreviousGtids::encode($next->gtidSet()));
    }

    public function testRefreshAfterRotationPreservesTheOriginalProgress(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (n INT)')], $this->store);
        $table = $this->store->load();
        $old = new Checkpoint('a', 'test', 'old', 500, [], $this->initial->schemaMetadata, 0,
            eventTimestamp: 123, lastGtid: self::A . ':3', gtidSet: self::A . ':1-3',
            sourceAddress: ['host' => 'a', 'port' => 3306]);
        $this->store->initialize($old, true);
        $fresh = new Checkpoint('a', 'test', 'new', 900, $table->tables, $table->schemaMetadata, 0);
        $this->store->refreshSchema($old, $fresh);
        $this->store->close();
        $saved = $this->store->load();
        self::assertEquals(CheckpointProgress::from($old),
            CheckpointProgress::from($saved));
        self::assertSame($fresh->tables, $saved->tables);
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
                $this->session->subscribe($start, $events, $this->store,
                    new SubscriptionOptions(static fn() => self::fail('不应交付')));
                self::fail($case);
            } catch (CheckpointException $e) {
                self::assertSame(CheckpointError::HISTORY_MISMATCH, $e->reason);
            }
            self::assertEquals($start, $this->store->load());
        }
    }

    /** S200。两节点可以有相同的文件名和偏移，不能省略 UUID 条件。 */
    public function testStaleSourceCannotPublishAtTheSamePhysicalPosition(): void
    {
        $old = $this->start('a', '');
        $this->store->initialize($old, true);
        $candidate = $this->start('b', '');
        self::assertSame([$old->file, $old->position], [$candidate->file, $candidate->position]);
        try {
            $this->session->subscribe($candidate, [$this->gtid(1), $this->query('CREATE TABLE t (id INT)')],
                $this->store);
            self::fail('过期的来源不能发布结构');
        } catch (CheckpointException $e) {
            self::assertSame(CheckpointError::INVALID_POSITION, $e->reason);
        }
        $this->store->close();
        self::assertEquals($old, $this->store->load());
    }

    public function testUnflushedBatchIsReplayedOnANewSource(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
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
            (new SubscriptionSession(batchSize: 3, intervalMs: 60000))->subscribe($start, $stream(1, 5), $this->store,
                new SubscriptionOptions($callback));
            self::fail('未模拟中断');
        } catch (RuntimeException $e) {
            self::assertSame('断开', $e->getMessage());
        }
        $this->store->close();
        $old = $this->store->load();
        self::assertSame(self::A . ':1-3', $old->gtidSet);
        self::assertSame('a', $old->serverUuid);
        $this->trackPositions();
        $this->position = 900;
        $candidate = $this->start('b', $old->gtidSet, $old);
        (new SubscriptionSession(batchSize: 3))->subscribe($candidate, $stream(4, 6), $this->store,
            new SubscriptionOptions($callback),
            start: new StreamStart(StartupSnapshot::from($old), $candidate->serverUuid, $candidate->sourceAddress));
        $this->store->close();
        $new = $this->store->load();
        self::assertSame([$this->position], $this->writes());
        self::assertSame([1, 2, 3, 4, 5, 4, 5, 6], $seen);
        self::assertSame(self::A . ':1-6', $new->gtidSet);
        self::assertSame('b', $new->serverUuid);
        self::assertSame($candidate->sourceAddress, $new->sourceAddress);
        self::assertSame($this->position, $new->position);
    }

    #[TestWith(['prefix'])]
    #[TestWith(['partial'])]
    #[TestWith(['complete'])]
    public function testHandoffProgressIsIndependentOfReceivedBytes(string $stage): void
    {
        $old = $this->start('a', self::A . ':1-100');
        $this->store->initialize($old, true);
        $config = new Config(['host' => 'a', 'port' => 3306, 'gtidMode' => true, 'standby' => [
            ['host' => 'b', 'port' => 3306], ['host' => 'c', 'port' => 3306],
        ]]);
        $sources = new SubscriptionSources();
        $sources->select($config, $old);
        $monitor = new SubscriptionMonitor();
        $retry = new SubscriptionRetry($monitor, new TransportFailure($monitor->connecting(...)), $sources);
        $monitor->restored($old);
        for ($i = 0; $i < 2; ++$i) {
            try {
                $retry->failed(new ReplicationEndedException());
            } catch (ReplicationEndedException $error) {
                $retry->decide($error, static fn() => false, static fn() => true);
                $monitor->retrying();
            }
        }
        $this->position = 4;
        $rotate = self::event(EventType::ROTATE, pack('P', 4) . 'log.2', 0, 32);
        $raw = hex2bin(trim(file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex')[13]));
        $format = $this->nextEvent(EventType::FORMAT_DESCRIPTION, substr($raw, Event::HEADER_LENGTH, -5)
            . str_repeat("\0", 5));
        $previous = $this->header(self::A . ':1-5');
        $heartbeat = self::event(EventType::HEARTBEAT, 'log.2', $this->position);
        $real = $this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.3');
        $this->position = 900;
        $events = [$rotate, $format, $previous, $heartbeat, $real, $format];
        if ($stage !== 'prefix') {
            array_push($events, $this->gtid(101), $this->query('BEGIN'));
            if ($stage === 'complete') {
                $events[] = $this->query('COMMIT');
            }
        }
        foreach (['b', 'c'] as $index => $uuid) {
            self::assertTrue($sources->next());
            $sources->select($config, $old);
            self::assertSame($uuid, $config->getHost());
            $session = new SubscriptionSession(batchSize: 3, monitor: $monitor);
            $before = $retry->attempts();
            $monitor->streaming(SourceInfo::fromAddress($config->address(), $uuid));
            $input = (static function () use ($events, $stage, $retry, $monitor, $before, $uuid) {
                yield from $events;
                // S367。首个空组已处理即可重置失败次数，批量落盘前仍保留旧源。
                self::assertSame($stage === 'complete' ? 0 : $before, $retry->attempts());
                $state = $monitor->snapshot();
                self::assertSame('a', $state->getDurablePosition()->serverUuid);
                self::assertEquals(new SourceInfo($uuid, 3306, $uuid), $state->getActiveSource());
                self::assertEquals(new SourceInfo('a', 3306, 'a'), $state->getDurableSource());
                self::assertSame(0, $state->getSourceChangeCount(SourceChangeType::DURABLE));
                if ($stage === 'complete') {
                    self::assertSame($uuid, $state->getProcessedPosition()->serverUuid);
                    self::assertSame(1, $state->getPendingTransactionCount());
                }
                throw new ReplicationEndedException();
            })();
            try {
                [$position, $stream] = GtidHandoff::open($uuid, GtidSet::parse($old->gtidSet),
                    $retry->watch($input, handoff: true),
                    $session->history, $session->isStopping(...));
                $retry->subscribed();
                self::assertSame(SubscriptionStatus::SUBSCRIBING, $monitor->snapshot()->getStatus());
                self::assertSame($before, $retry->attempts());
                $snapshot = StartupSnapshot::from($old)->withPosition($position, $config->address());
                $session->subscribe($snapshot, $stream, $this->store,
                    new SubscriptionOptions(static fn() => self::fail()),
                    start: new StreamStart(StartupSnapshot::from($old), $uuid, $config->address()),
                    onFirstGroup: $retry->progress(...));
                self::fail();
            } catch (ReplicationEndedException $error) {
                $state = $monitor->snapshot();
                self::assertNotNull($state->getLastHeartbeatTime());
                self::assertSame((count($events) - 3) * ($index + 1), $state->getReceivedEvents());
                $retry->decide($error, $session->isStopping(...), static function ($event) use ($stage, $index) {
                    self::assertSame($stage === 'prefix' ? DisconnectPhase::INITIALIZE : DisconnectPhase::SUBSCRIBE,
                        $event->getPhase());
                    self::assertSame($stage === 'complete' ? 1 : 3 + $index, $event->getAttempts());
                    return true;
                });
                $monitor->retrying();
                self::assertEquals($old, $this->store->load());
            }
        }
        self::assertSame($stage === 'complete', $sources->next());
    }

    #[TestWith(['prepare'])]
    #[TestWith(['missing'])]
    #[TestWith(['filtered'])]
    public function testFirstGroupProgressIncludesNonDeliveredGroups(string $kind): void
    {
        $xa = "X'61',X'',1";
        $events = match ($kind) {
            'prepare' => [$this->query("XA START $xa"), $this->query("XA END $xa"),
                $this->xaPrepare('a')],
            'missing' => [$this->query("XA COMMIT $xa")],
            'filtered' => [$this->query('BEGIN'), ...$this->insert('t', 1, 'other'), $this->query('COMMIT')],
        };
        $events[] = $this->query();
        $progress = 0;
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(static fn() => self::fail(), static fn() => true),
            onFirstGroup: static function () use (&$progress): void {
                ++$progress;
            });
        self::assertSame(1, $progress);
        self::assertSame($this->position, $this->store->load()->position);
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
            $monitor = new SubscriptionMonitor();
            $session = new SubscriptionSession(monitor: $monitor);
            $retry = new SubscriptionRetry($monitor, new TransportFailure($monitor->connecting(...)),
                new SubscriptionSources());
            $monitor->restored($old);
            $monitor->streaming(new SourceInfo('b', 3306, 'b'));
            $stream = $retry->watch([$rotate, $format, $previous, ...$body], handoff: true);
            [$position, $events] = GtidHandoff::open('b', GtidSet::parse($old->gtidSet), $stream,
                $session->history, $session->isStopping(...));
            $retry->subscribed();
            self::assertSame(900, $position->position);
            $snapshot = StartupSnapshot::from($old)->withPosition($position, $address);
            $session->subscribe($snapshot, $events, $this->store,
                new SubscriptionOptions(static fn() => self::fail('视图变更不能交付')),
                start: new StreamStart(StartupSnapshot::from($old), 'b', $address));
            // 自动定位已读取首个 GTID，交还连续流时不能二次计量。
            $state = $monitor->snapshot();
            self::assertSame('b', $state->getDurablePosition()->serverUuid);
            self::assertSame('b', $state->getDurableSource()->serverUuid);
            self::assertSame(1, $state->getSourceChangeCount(SourceChangeType::DURABLE));
            self::assertSame(1 + count($body), $state->getReceivedEvents());
            self::assertSame(strlen($previous->raw) + array_sum(array_map(static fn(Event $e) => strlen($e->raw), $body)),
                $state->getReceivedBytes());
            self::assertSame(1, $state->getProcessedTransactions());
            self::assertSame(0, $state->getDeliveredTransactions());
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

    public function testHandoffRejectsRepeatedAndMismatchedRotations(): void
    {
        $history = $this->session->history;
        $history->rememberFiles([['Log_name' => 'log.1', 'File_size' => 500],
            ['Log_name' => 'log.2', 'File_size' => 600]]);
        $real = self::event(EventType::ROTATE, pack('P', 4) . 'log.2', 500);
        $other = self::event(EventType::ROTATE, pack('P', 4) . 'log.3', 0, 32);
        $fake = self::event(EventType::ROTATE, pack('P', 4) . 'log.2', 0, 32);
        self::assertTrue($history->verifyRotation($real, 'log.1', 157, null, prefix: true));
        self::assertFalse($history->verifyRotation($fake, 'log.1', 157, null, prefix: true));
        foreach ([[$real, 'log.2'], [$other, 'log.2'], [$other, null]] as [$event, $expected]) {
            try {
                $history->verifyRotation($event, 'log.1', 157, $expected, prefix: true);
                self::fail('轮转必须有明确的后继文件');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
            }
        }
    }

    /** S380、S382、S388。活动源先改变，第二笔提交后才通知已确认源变化。 */
    #[TestWith(['b', 'b', 1])]
    #[TestWith(['alias', 'a', 0])]
    #[TestWith(['a', 'b', 1])]
    public function testSourceIdentityFollowsCommittedBatch(string $host, string $uuid, int $changes): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $old = $this->start('a', '', $this->store->load());
        $this->store->initialize($old, true);
        $monitor = new SubscriptionMonitor();
        $monitor->restored($old);
        $source = new SourceInfo($host, 3306, $uuid);
        $address = ['host' => $host, 'port' => 3306];
        $start = new StreamStart(StartupSnapshot::from($old), $uuid, $address);
        $active = $monitor->streaming($source);
        $order = [];
        if ($active !== null) {
            self::assertSame(SourceChangeType::ACTIVE, $active->getType());
            self::assertEquals(new SourceInfo('a', 3306, 'a'), $active->getPrevious());
            self::assertSame($source, $active->getCurrent());
            $order[] = $active->getType();
        }
        $events = [];
        foreach ([1, 2, 3] as $id) {
            array_push($events, $this->gtid($id), $this->query('BEGIN'));
            array_push($events, ...$this->insert('t', $id));
            $events[] = $this->query('COMMIT');
        }
        $states = [];
        $session = new SubscriptionSession(batchSize: 2, intervalMs: 60000, monitor: $monitor);
        $session->subscribe($this->startAt($start), $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use ($monitor, &$states, &$order): void {
                $order[] = $tx->getEvents()[0]->getAfter()['id'];
                $states[] = $monitor->snapshot();
                self::assertSame($tx->getServerUuid(), $monitor->snapshot()->getActiveSource()->serverUuid);
            }, onSourceChanged: function (SourceChangedEvent $event) use ($monitor, $source, &$order): void {
                $order[] = $event->getType();
                self::assertEquals(new SourceInfo('a', 3306, 'a'), $event->getPrevious());
                self::assertEquals($source, $event->getCurrent());
                $state = $monitor->snapshot();
                self::assertSame(1, $state->getSourceChangeCount(SourceChangeType::DURABLE));
                self::assertEquals($this->store->loadPosition(), $state->getDurablePosition());
                self::assertSame(0, $state->getPendingTransactionCount());
            }),
            start: $start);
        self::assertSame($changes ? [SourceChangeType::ACTIVE, 1, 2, SourceChangeType::DURABLE, 3] : [1, 2, 3], $order);
        self::assertCount(3, $states);
        foreach ($states as $index => $state) {
            self::assertEquals($source, $state->getActiveSource());
            self::assertSame($changes, $state->getSourceChangeCount(SourceChangeType::ACTIVE));
            self::assertEquals($index < 2 ? new SourceInfo('a', 3306, 'a') : $source, $state->getDurableSource());
            self::assertSame($state->getDurableSource()->serverUuid, $state->getDurablePosition()->serverUuid);
            self::assertSame($index < 2 ? 0 : $changes, $state->getSourceChangeCount(SourceChangeType::DURABLE));
        }
        self::assertSame($address, $this->store->load()->sourceAddress);
        self::assertSame($changes, $monitor->snapshot()->getSourceChangeCount(SourceChangeType::DURABLE));
    }

    /** S389、S390。活动地址已变更，B 未确认就回到 A，确认源仍使用旧地址。 */
    public function testActiveSourceUsesLastAliasWhenSwitchingBackBeforeCommit(): void
    {
        $monitor = new SubscriptionMonitor();
        $old = $this->start('a', '');
        $monitor->restored($old);
        $alias = new SourceInfo('vip', 3307, 'a');
        $other = new SourceInfo('vip', 3307, 'b');
        self::assertNull($monitor->streaming($alias));
        $monitor->disconnected();
        $monitor->restored($old);
        $out = $monitor->streaming($other);
        $monitor->disconnected();
        $monitor->restored($old);
        $back = $monitor->streaming($alias);
        self::assertEquals(new SourceChangedEvent(SourceChangeType::ACTIVE, $alias, $other), $out);
        self::assertEquals(new SourceChangedEvent(SourceChangeType::ACTIVE, $other, $alias), $back);
        $state = $monitor->snapshot();
        self::assertSame(2, $state->getSourceChangeCount(SourceChangeType::ACTIVE));
        self::assertSame(0, $state->getSourceChangeCount(SourceChangeType::DURABLE));
        self::assertEquals(new SourceInfo('a', 3306, 'a'), $state->getDurableSource());
    }

    /** 模拟交接完成后的物理起点。同源改地址时仍从旧断点读取。 */
    private function startAt(StreamStart $start): StartupSnapshot
    {
        $old = $start->snapshot->checkpoint;
        return $start->changesSource()
            ? $start->snapshot->withPosition(new BinlogPosition($old->file, $old->position, $start->sourceUuid), $start->address)
            : $start->snapshot;
    }

    /** S381、S383、S389、S395。中间不采样，活动变化可多于确认变化。 */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testConfirmedChangesAccumulateWithoutPolling(bool $interrupt): void
    {
        $monitor = new SubscriptionMonitor();
        $this->store->initialize($this->start('a', ''), true);
        $nodes = $interrupt ? ['b', 'c'] : ['b', 'b', 'a'];
        $order = [];
        $notify = static function (SourceChangedEvent $change) use (&$order): bool {
            $order[] = [$change->getType(), $change->getPrevious()->serverUuid, $change->getCurrent()->serverUuid];
            return false;
        };
        $next = 1;
        foreach ($nodes as $i => $uuid) {
            if ($i > 0) {
                $monitor->retrying();
            }
            $snapshot = $this->store->loadSnapshot();
            $monitor->restored($snapshot->checkpoint);
            $start = new StreamStart($snapshot, $uuid, ['host' => $uuid, 'port' => 3306]);
            $change = $monitor->streaming(new SourceInfo($uuid, 3306, $uuid));
            if ($change !== null) {
                $notify($change);
            }
            $this->position = $snapshot->checkpoint->position;
            $abort = $interrupt && $i === 0;
            $events = (function () use ($next, $abort) {
                yield $this->gtid($next);
                yield $this->query('BEGIN');
                yield $this->query('COMMIT');
                if ($abort) {
                    throw new ReplicationEndedException();
                }
            })();
            try {
                (new SubscriptionSession(monitor: $monitor))->subscribe($this->startAt($start), $events,
                    $this->store, new SubscriptionOptions(onSourceChanged: $notify),
                    start: $start);
                ++$next;
            } catch (ReplicationEndedException) {
                self::assertTrue($abort);
                self::assertSame('a', $this->store->load()->serverUuid);
            }
            $monitor->disconnected();
        }
        $state = $monitor->snapshot();
        $last = $interrupt ? 'c' : 'a';
        $active = SourceChangeType::ACTIVE;
        $durable = SourceChangeType::DURABLE;
        self::assertSame($interrupt
            ? [[$active, 'a', 'b'], [$active, 'b', 'c'], [$durable, 'a', 'c']]
            : [[$active, 'a', 'b'], [$durable, 'a', 'b'], [$active, 'b', 'a'], [$durable, 'b', 'a']], $order);
        self::assertNull($state->getActiveSource());
        self::assertEquals(new SourceInfo($last, 3306, $last), $state->getDurableSource());
        self::assertSame(2, $state->getSourceChangeCount($active));
        self::assertSame($interrupt ? 1 : 2, $state->getSourceChangeCount($durable));
        self::assertSame($state->getSourceChangeCount($durable), $monitor->snapshot()->getSourceChangeCount($durable));
    }

    /** S384、S403。首次落盘可以发生在没有业务回调的路径上，也可以由停止时的尾刷触发。 */
    #[TestWith(['prepare'])]
    #[TestWith(['missing'])]
    #[TestWith(['rotate'])]
    #[TestWith(['heartbeat'])]
    #[TestWith(['stop'])]
    public function testSourceConfirmationWithoutAnotherCallback(string $kind): void
    {
        $old = $this->start('a', '');
        $this->store->initialize($old, true);
        $start = new StreamStart(StartupSnapshot::from($old), 'b', ['host' => 'b', 'port' => 3306]);
        $monitor = new SubscriptionMonitor();
        $monitor->restored($old);
        $monitor->streaming(new SourceInfo('b', 3306, 'b'));
        $session = new SubscriptionSession(monitor: $monitor, stopping: fn() => $this->stopping);
        $stream = (function () use ($kind, $monitor) {
            yield $this->gtid(1);
            if ($kind === 'missing') {
                yield $this->query("XA COMMIT X'61',X'',1");
            } elseif ($kind === 'prepare') {
                yield $this->query("XA START X'61',X'',1");
                yield $this->query("XA END X'61',X'',1");
                yield $this->xaPrepare('a');
            } else {
                yield $this->query('BEGIN');
                yield $this->query('COMMIT');
                self::assertSame(0, $monitor->snapshot()->getSourceChangeCount(SourceChangeType::DURABLE));
                if ($kind === 'stop') {
                    $this->stopping = true;
                    return;
                }
                if ($kind === 'rotate') {
                    yield $this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.2');
                    $this->position = 4;
                    $description = hex2bin(trim(file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex')[13]));
                    yield $this->nextEvent(EventType::FORMAT_DESCRIPTION,
                        substr($description, Event::HEADER_LENGTH, -5) . str_repeat("\0", 5));
                    yield $this->header(self::A . ':1');
                } else {
                    usleep(1020000);
                    yield self::event(EventType::HEARTBEAT, self::FILE, $this->position);
                }
            }
            self::assertSame(1, $monitor->snapshot()->getSourceChangeCount(SourceChangeType::DURABLE), '必须在流结束之前确认');
        })();
        $calls = 0;
        $options = new SubscriptionOptions(
            onTransaction: static fn() => self::fail(),
            onMissingXa: static fn() => $kind === 'missing',
            onSourceChanged: function (SourceChangedEvent $event) use ($monitor, &$calls): void {
                ++$calls;
                self::assertSame(SourceChangeType::DURABLE, $event->getType());
                self::assertSame('a', $event->getPrevious()->serverUuid);
                self::assertSame('b', $event->getCurrent()->serverUuid);
                self::assertSame(1, $monitor->snapshot()->getSourceChangeCount($event->getType()));
                self::assertSame(1, $monitor->snapshot()->getProcessedTransactions());
                self::assertSame(0, $monitor->snapshot()->getPendingTransactionCount());
                self::assertEquals($this->store->loadPosition(), $monitor->snapshot()->getDurablePosition());
            },
        );
        $session->subscribe($this->startAt($start), $stream, $this->store, $options, $start);
        self::assertSame(1, $calls);
        self::assertSame('b', $this->store->load()->serverUuid);
        self::assertSame(1, $monitor->snapshot()->getSourceChangeCount(SourceChangeType::DURABLE));
        self::assertSame('b', $monitor->snapshot()->getDurableSource()->serverUuid);
    }

    public function testStorageFailurePreservesOriginalAddressSetAndSchema(): void
    {
        $old = $this->start('a', '');
        $this->store->initialize($old, true);
        $this->position = 900;
        $candidate = $this->start('b', '');
        (new PDO('sqlite:' . $this->store->path))->exec("CREATE TRIGGER block BEFORE UPDATE ON cdc_checkpoint
            BEGIN SELECT RAISE(ABORT, '拒绝首次换源提交'); END");
        $monitor = new SubscriptionMonitor();
        $monitor->restored($old);
        try {
            (new SubscriptionSession(monitor: $monitor))->subscribe($candidate,
                [$this->gtid(1), $this->query('CREATE TABLE t (id INT)')],
                $this->store,
                new SubscriptionOptions(onSourceChanged: static fn() => self::fail('首次写入失败不能通知 DURABLE')),
                start: new StreamStart(StartupSnapshot::from($old), $candidate->serverUuid, $candidate->sourceAddress));
            self::fail('未模拟存储中断');
        } catch (CheckpointException $e) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $e->reason);
        }
        self::assertEquals(new SourceInfo('a', 3306, 'a'), $monitor->snapshot()->getDurableSource());
        self::assertSame(0, $monitor->snapshot()->getSourceChangeCount(SourceChangeType::DURABLE));
        $this->store->close();
        self::assertEquals($old, $this->store->load());
    }
}
