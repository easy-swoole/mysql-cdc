<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use RuntimeException;

final class SubscriptionSessionTest extends SubscriptionTestCase
{
    public function testWrongByteOrderCannotAcknowledgeAndCorrectMapCanRetry(): void
    {
        $this->session->run($this->initial, [self::query(300,
            'CREATE TABLE t (e ENUM(X\'00E9\') CHARACTER SET utf16)')], $this->store,
            static fn(Transaction $tx) => self::assertTrue($tx->isDdl()));
        $before = $this->store->load();
        $events = static function (string $member): array {
            $map = pack('Vvv', 1, 0, 1) . "\x04test\0\x01t\0\x01\xfe\x02\xf7\x01\x01"
                . "\x06\x04\x01\x02" . $member;
            $row = pack('VvvvCCCC', 1, 0, 1, 2, 1, 1, 0, 1);
            return [self::query(400, 'BEGIN'), self::event(EventType::TABLE_MAP, $map, 500),
                self::event(EventType::WRITE_ROWS, $row, 600), self::query(700, 'COMMIT')];
        };
        try {
            (new SubscriptionSession())->run($before, $events("\xe9\x00"), $this->store,
                static fn() => self::fail('成员字节序错误时不能交付'));
            self::fail('应在 TABLE_MAP 处拒绝错误的成员定义');
        } catch (BinlogException $error) {
            self::assertStringContainsString('TABLE_MAP 下一位置 500', $error->getMessage());
        }
        self::assertEquals($before, $this->store->load());
        $seen = [];
        (new SubscriptionSession())->run($this->store->load(), $events("\x00\xe9"), $this->store,
            static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->getEvents()[0]->getAfter();
            });
        self::assertSame([['e' => 'é']], $seen);
        self::assertSame([300, 700], $this->writes());
    }

    public function testReplayReusesTablesButIsolatesUnconfirmedDdl(): void
    {
        $this->session->run($this->initial, [self::query(300, 'CREATE TABLE t (id INT)')],
            $this->store, static fn(Transaction $tx) => self::assertTrue($tx->isDdl()));
        $snapshot = $this->store->loadSnapshot();
        $original = $snapshot->repository()->getTable('test', 't');
        $events = [self::query(400, 'ALTER TABLE t ADD value INT'), self::query(500, 'DROP TABLE t')];
        $failure = new RuntimeException('回调失败');
        $seen = [];
        foreach ([true, false] as $fail) {
            $session = new SubscriptionSession();
            try {
                $session->run($snapshot, $events, $this->store,
                    static function (Transaction $tx) use ($original, $fail, $failure, $session, &$seen): bool {
                        $change = $tx->getEvents()[0]->getSchemaChanges()[0];
                        self::assertSame($original, $change->beforeSchema);
                        $seen[] = $change->afterSchema->getColumnNames();
                        if ($fail) {
                            throw $failure;
                        }
                        $session->stop();
                        return false;
                    });
            } catch (RuntimeException $error) {
                self::assertSame($failure, $error);
                self::assertEquals($snapshot->checkpoint, $this->store->load());
            }
            self::assertSame(['id'], $snapshot->repository()->getTable('test', 't')->getColumnNames());
        }
        self::assertSame([['id', 'value'], ['id', 'value']], $seen);
        self::assertSame([300, 400], $this->writes());
        self::assertSame(['id', 'value'], array_column($this->store->load()->tables['t'], 'COLUMN_NAME'));
    }

    public function testBatchSizeAndCleanEnd(): void
    {
        $events = (function () {
            for ($i = 1; $i <= 1001; ++$i) {
                yield self::query(200 + 100 * $i);
            }
            self::assertSame([100200], $this->writes());
        })();
        $this->consume($events);
        self::assertSame([100200, 100300], $this->writes());
    }

    public function testHeartbeatFlushesOnlyPreviouslyConfirmedPosition(): void
    {
        $this->consume((function () {
            yield self::query(300);
            self::assertSame([], $this->writes());
            usleep(1_020_000);
            yield self::event(EventType::HEARTBEAT, 'log.1', 800);
            self::assertSame([300], $this->writes());
        })());
        self::assertSame(300, $this->store->load()->position);
        self::assertSame(hash('sha256', $this->initial->historyDigest . self::query(300)->raw), $this->store->load()->historyDigest);
    }

    public function testIdleHeartbeatsDoNotWriteAndAllowStop(): void
    {
        $this->consume((function () {
            yield self::event(EventType::HEARTBEAT, 'log.1', 800);
            yield self::event(EventType::HEARTBEAT_V2, 'log.1', 800);
            $this->session->stop();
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
        $scan = static fn(array $events, int $end) => BinlogHistory::prefix(
            $stream($events), 'binlog.000003', $end, $end, 1.0
        )[0];
        self::assertSame($scan([$rotate, $format], 4), $scan([$rotate, $beat, $format], 4));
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
        BinlogHistory::prefix($stalled, 'binlog.000003', 500, 500, 0.001);
    }

    public function testStopDuringAssemblyOnlyFlushesPreviousEmptyTransaction(): void
    {
        $this->consume((function () {
            yield self::query(300);
            yield self::query(400, 'BEGIN');
            yield self::query(500, 'CREATE TABLE partial (id INT)');
            $this->session->stop();
            yield self::query(600, 'COMMIT');
            self::fail('停止后不应继续拉取');
        })());
        self::assertSame([300], $this->writes());
        self::assertSame([], $this->store->load()->tables);
        self::assertSame(hash('sha256', $this->initial->historyDigest . self::query(300)->raw), $this->store->load()->historyDigest);
    }

    public function testCallbackAndDdlAbsorbPriorEmptyTransactionsAtomically(): void
    {
        $events = [self::query(300), self::query(400), self::query(500, 'CREATE TABLE t (id INT)')];
        $this->session->run($this->initial, $events, $this->store, function (Transaction $tx): void {
            self::assertSame([], $this->writes());
            self::assertTrue($tx->isDdl());
            $this->session->stop();
        });
        self::assertSame([500], $this->writes());
        self::assertArrayHasKey('t', $this->store->load()->tables);
    }

    public function testRealRotationUsesBodyAndSkipsSyntheticRotations(): void
    {
        $lines = file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES);
        $decoder = new EventDecoder(Checksum::CRC32);
        $this->consume((function () use ($lines, $decoder) {
            yield self::event(EventType::ROTATE, pack('P', 157) . 'log.1', 0, 32);
            yield self::query(300);
            yield $decoder->decode(hex2bin($lines[11]));
            yield $decoder->decode(hex2bin($lines[12]));
            self::assertSame([], $this->writes(), '要先验证新文件头');
            yield $decoder->decode(hex2bin($lines[13]));
        })());
        self::assertSame([4], $this->writes());
        self::assertSame('binlog.000003', $this->store->load()->file);
        self::assertSame(123, $this->store->load()->eventTimestamp);
        self::assertNotNull($this->store->load()->historyDigest);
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

    public function testRotationCannotSkipUnverifiedPrefix(): void
    {
        $this->expectException(CheckpointException::class);
        $this->consume([self::event(EventType::ROTATE, pack('P', 27) . 'log.2', 360)]);
    }

    public function testRotationInOpenTransactionCannotAdvance(): void
    {
        try {
            $this->consume([self::query(300, 'BEGIN'), self::event(EventType::ROTATE, pack('P', 4) . 'log.2', 360)]);
            self::fail('事务中途轮转必须停止');
        } catch (BinlogException $error) {
            self::assertStringContainsString('事务尚未结束', $error->getMessage());
        }
        self::assertSame([], $this->writes());
    }
}
