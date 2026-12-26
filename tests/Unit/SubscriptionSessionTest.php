<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\CheckpointProgress;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Runtime\BinlogScanner;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use RuntimeException;

final class SubscriptionSessionTest extends SubscriptionTestCase
{
    public function testUnknownServerCollationStopsOnlyWhenDatabaseNeedsIt(): void
    {
        $this->session->subscribe($this->initial, [$this->query('DROP DATABASE test')], $this->store);
        $base = $this->store->load();
        $status = pack('Cvvv', 4, 255, 255, 65535);
        $body = pack('VVCvv', 1, 0, 4, 0, strlen($status)) . $status . "test\0CREATE DATABASE test";
        try {
            $this->session->subscribe($base, [$this->nextEvent(EventType::QUERY, $body)], $this->store,
                new SubscriptionOptions(static fn() => self::fail('无法确定库默认值时不能交付')));
            self::fail();
        } catch (BinlogException $error) {
            self::assertStringContainsString('65535', $error->getMessage());
            self::assertEquals($base, $this->store->load());
        }
        $this->position = $base->position;
        $event = $this->nextEvent(EventType::QUERY, $body . ' COLLATE utf8mb4_bin');
        $this->session->subscribe($base, [$event], $this->store);
        self::assertSame('utf8mb4_bin', $this->store->load()->schemaMetadata['collation']);
    }

    public function testFailureDoesNotConfirmFirstGroupOrNotifyRetry(): void
    {
        $progress = 0;
        try {
            $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store,
                new SubscriptionOptions(static fn() => throw new RuntimeException('交付失败')),
                onFirstGroup: static function () use (&$progress): void {
                    ++$progress;
                });
            self::fail('必须传递回调异常');
        } catch (RuntimeException $e) {
            self::assertSame('交付失败', $e->getMessage());
        }
        self::assertSame(0, $progress);
        self::assertEquals($this->initial, $this->store->load());
    }

    private function trackSchemaWrites(): PDO
    {
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec('CREATE TABLE schema_writes (op TEXT)');
        foreach (['INSERT', 'UPDATE', 'DELETE'] as $op) {
            $db->exec("CREATE TRIGGER track_{$op} AFTER {$op} ON cdc_schema
                BEGIN INSERT INTO schema_writes VALUES ('{$op}'); END");
        }
        return $db;
    }

    public function testLargeRowTransactionOnlyWritesPosition(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT PRIMARY KEY)')],
            $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $db = $this->trackSchemaWrites();
        $start = $this->store->load();
        $rows = pack('VvvvCC', 1, 0, 1, 2, 1, 1);
        for ($id = 1; $id <= 100000; $id++) {
            $rows .= pack('CV', 0, $id);
        }
        $calls = 0;
        (new SubscriptionSession())->subscribe($start, [
            $this->query('BEGIN'),
            $this->nextEvent(EventType::TABLE_MAP, pack('Vvv', 1, 0, 1) . "\x04test\0\x01t\0\x01\x03\x00\x00"),
            $this->nextEvent(EventType::WRITE_ROWS, $rows),
            $this->query('COMMIT'),
        ], $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$calls): void {
                $calls++;
                self::assertFalse($tx->isDdl());
                self::assertSame([], $tx->getDdlEvents());
                self::assertCount(100000, $tx->getEvents());
                foreach ($tx->getEvents() as $i => $event) {
                    if ($event->getAfter()['id'] !== $i + 1) {
                        self::fail("第 {$i} 个事件的主键顺序错误");
                    }
                }
            }));
        self::assertSame(1, $calls);
        self::assertSame([$start->position, $this->position], $this->writes());
        self::assertSame([], $db->query('SELECT op FROM schema_writes')->fetchAll(PDO::FETCH_COLUMN));
    }

    public function testMixedDdlAndRowsRetryTogether(): void
    {
        $db = $this->trackSchemaWrites();
        $events = [
            $this->query('BEGIN'), $this->query('CREATE TABLE t (id INT)'),
            ...$this->insert('t', 7), ...$this->insert('t', 8), $this->query('COMMIT'),
        ];
        $calls = 0;
        $accept = static function (Transaction $tx) use (&$calls): void {
            self::assertTrue($tx->isDdl());
            self::assertCount(3, $tx->getEvents());
            [$ddl, $first, $second] = $tx->getEvents();
            self::assertSame([$ddl], $tx->getDdlEvents());
            self::assertSame(['DDL', 'INSERT', 'INSERT'], [
                $ddl->getType()->name, $first->getType()->name, $second->getType()->name,
            ]);
            self::assertSame([7, 8], [$first->getAfter()['id'], $second->getAfter()['id']]);
            if (++$calls === 1) {
                throw new RuntimeException('下游失败');
            }
        };
        try {
            $this->session->subscribe($this->initial, $events, $this->store, new SubscriptionOptions($accept));
            self::fail('混合事务必须整体重试');
        } catch (RuntimeException $error) {
            self::assertSame('下游失败', $error->getMessage());
        }
        $this->store->close();
        self::assertEquals($this->initial, $this->store->load());
        self::assertSame([], $this->writes());
        (new SubscriptionSession())->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions($accept));
        self::assertSame(2, $calls);
        self::assertSame([$this->position], $this->writes());
        self::assertSame(['INSERT'], $db->query('SELECT op FROM schema_writes')->fetchAll(PDO::FETCH_COLUMN));
        self::assertArrayHasKey('t', $this->store->load()->tables);
    }

    public function testStrictModeChecksLiveAndRestoredXaImages(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT, v INT)')],
            $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $before = $this->store->load();
        $xa = "X'00ff',X'01',1";
        $prepare = [
            $this->query("XA START {$xa}"),
            $this->nextEvent(EventType::TABLE_MAP, pack('Vvv', 1, 0, 1) . "\x04test\0\x01t\0\x02\x03\x03\x00\x03"),
            $this->nextEvent(EventType::WRITE_ROWS, pack('VvvvCCCV', 1, 0, 1, 2, 2, 1, 0, 7)),
            $this->query("XA END {$xa}"),
            $this->nextEvent(EventType::XA_PREPARE, pack('CVVV', 0, 1, 2, 1) . "\x00\xff\x01"),
        ];
        $commit = [$this->query("XA COMMIT {$xa}")];
        $noDelivery = static fn() => self::fail('不能交付未准备或镜像不完整的分支');
        foreach ([$prepare, $commit] as $i => $segment) {
            $start = $this->store->load();
            try {
                (new SubscriptionSession())->subscribe($start, $segment, $this->store,
                    new SubscriptionOptions($noDelivery));
                self::fail('严格模式必须拒绝不完整镜像');
            } catch (BinlogException $error) {
                self::assertStringContainsString('test.t 行镜像不完整', $error->getMessage());
            }
            self::assertEquals($start, $this->store->load());
            self::assertCount($i, $this->store->pendingXa());
            if ($i === 0) {
                (new SubscriptionSession(true))->subscribe($before, $prepare, $this->store,
                    new SubscriptionOptions($noDelivery));
                $this->store->close();
            }
        }
        (new SubscriptionSession(true))->subscribe($this->store->load(), $commit, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use ($xa): void {
                self::assertSame($xa, $tx->getXaId());
                self::assertSame(['id' => 7], $tx->getEvents()[0]->getAfter());
            }));
        self::assertSame([], $this->store->pendingXa());
        self::assertSame($this->position, $this->store->load()->position);
    }

    /** S160。停机期间正常记录的同类型列重排必须在两条行事件之间生效。 */
    public function testResumeUsesTheColumnOrderAtEachLoggedChange(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT, a INT, b INT)')], $this->store);
        $this->store->close();
        $insert = function (int $id, int $first, int $second): array {
            $map = pack('Vvv', 1, 0, 1) . "\x04test\0\x01t\0\x03\x03\x03\x03\x00\x07";
            $row = pack('VvvvCCCV3', 1, 0, 1, 2, 3, 7, 0, $id, $first, $second);
            return [$this->query('BEGIN'), $this->nextEvent(EventType::TABLE_MAP, $map),
                $this->nextEvent(EventType::WRITE_ROWS, $row), $this->query('COMMIT')];
        };
        $events = [...$insert(1, 10, 20), $this->query('ALTER TABLE t MODIFY b INT AFTER id'), ...$insert(2, 30, 40)];
        $rows = [];
        (new SubscriptionSession())->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$rows): void {
                $rows[] = $tx->isDdl() ? 'ALTER' : $tx->getEvents()[0]->getAfter();
            }));
        self::assertSame([['id' => 1, 'a' => 10, 'b' => 20], 'ALTER', ['id' => 2, 'b' => 30, 'a' => 40]], $rows);
        self::assertSame($this->position, $this->store->load()->position);
    }

    public function testConflictingCharacterLayoutStopsAtMapAndPreservesCheckpoint(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t(s VARCHAR(8) CHARACTER SET latin1)')],
            $this->store);
        $start = $this->store->load();
        foreach ([[8, 11], [9, 8], [8, 8]] as [$width, $collation]) {
            $this->position = $start->position;
            $map = pack('Vvv', 1, 0, 1) . "\4test\0\1t\0\1\x0f\2" . pack('v', $width) . "\1\3\1" . chr($collation);
            $events = [$this->query('BEGIN'), $this->nextEvent(EventType::TABLE_MAP, $map),
                $this->nextEvent(EventType::WRITE_ROWS, pack('Vvvv', 1, 0, 1, 2) . "\1\1\0\1\xe9"), $this->query('COMMIT')];
            $delivered = [];
            try {
                (new SubscriptionSession())->subscribe($start, $events, $this->store,
                    new SubscriptionOptions(static function (Transaction $tx) use (&$delivered) {
                        $delivered[] = $tx->getEvents()[0]->getAfter();
                    }));
                self::assertSame([8, 8], [$width, $collation]);
                self::assertSame([['s' => "\xe9"]], $delivered);
                self::assertSame($this->position, $this->store->load()->position);
            } catch (BinlogException $error) {
                self::assertNotSame([8, 8], [$width, $collation]);
                self::assertStringContainsString('TABLE_MAP 下一位置', $error->getMessage());
                self::assertSame([], $delivered);
                self::assertEquals($start, $this->store->load());
            }
        }
    }

    public function testWrongByteOrderCannotAcknowledgeAndCorrectMapCanRetry(): void
    {
        $this->session->subscribe($this->initial, [$this->query(
            'CREATE TABLE t (e ENUM(X\'00E9\') CHARACTER SET utf16)')], $this->store,
            new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $before = $this->store->load();
        $events = function (string $member) use ($before): array {
            $this->position = $before->position;
            $map = pack('Vvv', 1, 0, 1) . "\x04test\0\x01t\0\x01\xfe\x02\xf7\x01\x01"
                . "\x06\x04\x01\x02" . $member;
            $row = pack('VvvvCCCC', 1, 0, 1, 2, 1, 1, 0, 1);
            return [$this->query('BEGIN'), $this->nextEvent(EventType::TABLE_MAP, $map),
                $this->nextEvent(EventType::WRITE_ROWS, $row), $this->query('COMMIT')];
        };
        try {
            (new SubscriptionSession())->subscribe($before, $events("\xe9\x00"), $this->store,
                new SubscriptionOptions(static fn() => self::fail('成员字节序错误时不能交付')));
            self::fail('应在 TABLE_MAP 处拒绝错误的成员定义');
        } catch (BinlogException $error) {
            self::assertStringContainsString('TABLE_MAP 下一位置', $error->getMessage());
        }
        self::assertEquals($before, $this->store->load());
        $seen = [];
        (new SubscriptionSession())->subscribe($this->store->load(), $events("\x00\xe9"), $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->getEvents()[0]->getAfter();
            }));
        self::assertSame([['e' => 'é']], $seen);
        self::assertSame([$before->position, $this->position], $this->writes());
    }

    public function testReplayReusesTablesButIsolatesUnconfirmedDdl(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')],
            $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $snapshot = $this->store->loadSnapshot();
        $original = $snapshot->repository()->getTable('test', 't');
        $events = [$this->query('ALTER TABLE t ADD value INT'), $this->query('DROP TABLE t')];
        $failure = new RuntimeException('回调失败');
        $seen = [];
        foreach ([true, false] as $fail) {
            $session = new SubscriptionSession(stopping: fn() => $this->stopping);
            try {
                $session->subscribe($snapshot, $events, $this->store,
                    new SubscriptionOptions(function (Transaction $tx) use ($original, $fail, $failure, &$seen): bool {
                        $change = $tx->getEvents()[0]->getSchemaChanges()[0];
                        self::assertSame($original, $change->beforeSchema);
                        $seen[] = $change->afterSchema->getColumnNames();
                        if ($fail) {
                            throw $failure;
                        }
                        $this->stopping = true;
                        return false;
                    }));
            } catch (RuntimeException $error) {
                self::assertSame($failure, $error);
                self::assertEquals($snapshot->checkpoint, $this->store->load());
            }
            self::assertSame(['id'], $snapshot->repository()->getTable('test', 't')->getColumnNames());
        }
        self::assertSame([['id', 'value'], ['id', 'value']], $seen);
        self::assertSame([$snapshot->checkpoint->position, $events[0]->nextPosition], $this->writes());
        self::assertSame(['id', 'value'], array_column($this->store->load()->tables['t'], 'COLUMN_NAME'));
    }

    public function testPositionUpdateSurvivesDdlFailureAndReopen(): void
    {
        $run = function (array $events): void {
            (new SubscriptionSession())->subscribe($this->store->load(), $events, $this->store,
                new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        };
        $run([$this->query()]);
        $first = $this->position;
        $run([$this->query('CREATE TABLE t (id INT)')]);
        $ddl = $this->position;
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec("CREATE TRIGGER fail BEFORE UPDATE ON cdc_checkpoint BEGIN SELECT RAISE(ABORT,'busy'); END");
        $retry = [$this->query()];
        try {
            $run($retry);
            self::fail('写入失败不能确认');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
        }
        self::assertSame($ddl, $this->store->load()->position);
        $db->exec('DROP TRIGGER fail');
        $run($retry);
        $confirmed = $this->position;
        try {
            $this->store->advance(new BinlogPosition(self::FILE, $ddl, 'source'),
                new CheckpointProgress(new BinlogPosition('log.2', 4, 'source'), null));
            self::fail('旧位点不能覆盖已确认的位点');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::INVALID_POSITION, $error->reason);
        }
        $run([$this->query()]);
        $beforeClose = $this->position;
        $this->store->close();
        $run([$this->query()]);
        self::assertSame([$first, $ddl, $confirmed, $beforeClose, $this->position], $this->writes());
        self::assertArrayHasKey('t', $this->store->load()->tables);
    }

    public function testBatchSizeAndCleanEnd(): void
    {
        $size = strlen($this->query()->raw);
        $this->position = $this->initial->position;
        $batch = $this->position + $size * 1000;
        $events = (function () use ($batch) {
            for ($i = 1; $i <= 1001; ++$i) {
                yield $this->query();
            }
            self::assertSame([$batch], $this->writes());
        })();
        $this->consume($events);
        self::assertSame([$batch, $batch + $size], $this->writes());
    }

    public function testHeartbeatFlushesOnlyPreviouslyConfirmedPosition(): void
    {
        $empty = $this->query();
        $this->consume((function () use ($empty) {
            yield $empty;
            self::assertSame([], $this->writes());
            usleep(1_020_000);
            yield self::event(EventType::HEARTBEAT, 'log.1', 800);
            self::assertSame([$empty->nextPosition], $this->writes());
        })());
        self::assertSame($empty->nextPosition, $this->store->load()->position);
        self::assertSame($empty->nextPosition, $this->store->load()->position);
    }

    public function testIdleHeartbeatsDoNotWriteAndAllowStop(): void
    {
        $this->consume((function () {
            yield self::event(EventType::HEARTBEAT, 'log.1', 800);
            yield self::event(EventType::HEARTBEAT_V2, 'log.1', 800);
            $this->stopping = true;
            yield self::event(EventType::HEARTBEAT, 'log.1', 800);
            self::fail('收到停止请求后不能继续读取');
        })());
        self::assertSame([], $this->writes());
        self::assertEquals($this->initial, $this->store->load());
    }

    public function testHistoryIgnoresHeartbeatPositionsButRejectsRealGaps(): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $decoder = new EventDecoder(Checksum::CRC32);
        $rotate = $decoder->decode(hex2bin($lines[12]));
        $format = $decoder->decode(hex2bin($lines[13]));
        $first = self::event(EventType::IGNORABLE, str_repeat('a', 300 - $format->nextPosition - 19), 300);
        $last = self::event(EventType::IGNORABLE, str_repeat('b', 181), 500);
        $beat = self::event(EventType::HEARTBEAT, 'binlog.000003', 800);
        $v2 = self::event(EventType::HEARTBEAT_V2, 'binlog.000003', 800);
        $stream = static function (array $events) {
            yield from $events;
            self::fail('不应预读下一条事件');
        };
        $scan = static function (array $events, int $end) use ($stream): array {
            $file = 'binlog.000003';
            $range = BinlogScanner::bounded($stream($events), $file, $file, $end);
            return iterator_to_array((new BinlogHistory())->trackFrom($file, 4, $range), false);
        };
        self::assertSame([$rotate, $format], $scan([$rotate, $beat, $format], $format->nextPosition));
        self::assertSame($scan([$rotate, $format, $first, $last], 500),
            $scan([$rotate, $format, $first, $beat, $v2, $last], 500));
        try {
            $gap = self::event(EventType::IGNORABLE, str_repeat('b', 181), 501);
            $scan([$rotate, $format, $first, $beat, $gap], 500);
            self::fail('物理事件断档不能通过');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
        }

        $stalled = (static function () use ($rotate, $format, $first, $beat) {
            yield from [$rotate, $format, $first];
            usleep(5000);
            yield $beat;
        })();
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('物理事件停在 300');
        iterator_to_array(BinlogScanner::bounded($stalled, 'binlog.000003', 'binlog.000003', 500, 4, 0.001));
    }

    public function testStopDuringAssemblyOnlyFlushesPreviousEmptyTransaction(): void
    {
        $empty = $this->query();
        $this->consume((function () use ($empty) {
            yield $empty;
            yield $this->query('BEGIN');
            yield $this->query('CREATE TABLE partial (id INT)');
            $this->stopping = true;
            yield $this->query('COMMIT');
            self::fail('停止后不应继续拉取');
        })());
        self::assertSame([$empty->nextPosition], $this->writes());
        self::assertSame([], $this->store->load()->tables);
        self::assertSame($empty->nextPosition, $this->store->load()->position);
    }

    public function testCallbackAndDdlAbsorbPriorEmptyTransactionsAtomically(): void
    {
        $events = [$this->query(), $this->query(), $this->query('CREATE TABLE t (id INT)')];
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(function (Transaction $tx): void {
                self::assertSame([], $this->writes());
                self::assertTrue($tx->isDdl());
                $this->stopping = true;
            }));
        self::assertSame([$this->position], $this->writes());
        self::assertArrayHasKey('t', $this->store->load()->tables);
    }

    public function testRealRotationUsesBodyAndSkipsSyntheticRotations(): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $decoder = new EventDecoder(Checksum::CRC32);
        $this->consume((function () use ($lines, $decoder) {
            yield self::event(EventType::ROTATE, pack('P', 157) . 'log.1', 0, 32);
            yield $this->query();
            yield $this->nextEvent(EventType::IGNORABLE, str_repeat('x', 895 - $this->position - 19));
            yield $decoder->decode(hex2bin($lines[11]));
            yield $decoder->decode(hex2bin($lines[12]));
            self::assertSame([], $this->writes(), '要先验证新文件头');
            yield $decoder->decode(hex2bin($lines[13]));
            yield $decoder->decode(hex2bin($lines[15]));
            self::assertSame([], $this->writes(), '心跳不能结束文件头');
            yield $decoder->decode(hex2bin($lines[14]));
        })());
        self::assertSame([157], $this->writes());
        self::assertSame('binlog.000003', $this->store->load()->file);
        self::assertSame(123, $this->store->load()->eventTimestamp);
    }

    public function testSyntheticJumpWithoutEvidenceCannotAdvance(): void
    {
        try {
            $this->consume([self::event(EventType::ROTATE, pack('P', 4) . 'log.3', 0, 32)]);
            self::fail('未知跨文件跳转必须停止');
        } catch (CheckpointException $error) {
            self::assertSame([], $this->writes());
        }
    }

    public function testRotationMustStartAtFilePositionFour(): void
    {
        $this->expectException(CheckpointException::class);
        $this->consume([$this->nextEvent(EventType::ROTATE, pack('P', 27) . 'log.2')]);
    }

    public function testRotationInOpenTransactionCannotAdvance(): void
    {
        try {
            $this->consume([$this->query('BEGIN'), $this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.2')]);
            self::fail('事务中途轮转必须停止');
        } catch (BinlogException $error) {
            self::assertStringContainsString('事务尚未结束', $error->getMessage());
        }
        self::assertSame([], $this->writes());
    }
}
