<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use PHPUnit\Framework\TestCase;

final class SubscriptionSessionTest extends TestCase
{
    private CheckpointStore $store;
    private Checkpoint $initial;
    private SubscriptionSession $session;

    protected function setUp(): void
    {
        $this->session = new SubscriptionSession();
        $this->store = new CheckpointStore(tempnam(sys_get_temp_dir(), 'cdc-session-'));
        $this->initial = new Checkpoint('source', 'test', 'log.1', 157, [],
            ['collation' => 'utf8mb4_0900_ai_ci', 'tables' => []], 0);
        $this->store->initialize($this->initial);
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec('CREATE TABLE writes (pos INTEGER);
            CREATE TRIGGER track AFTER UPDATE ON cdc_checkpoint
            BEGIN INSERT INTO writes VALUES (new.binlog_position); END');
    }

    protected function tearDown(): void
    {
        $this->store->close();
        foreach (['', '-wal', '-shm'] as $suffix) {
            $file = $this->store->path . $suffix;
            if (is_file($file)) {
                unlink($file);
            }
        }
    }

    private function writes(): array
    {
        $db = new PDO('sqlite:' . $this->store->path);
        return $db->query('SELECT pos FROM writes ORDER BY rowid')->fetchAll(PDO::FETCH_COLUMN);
    }

    private static function event(EventType $type, string $body, int $next, int $flags = 0): Event
    {
        $raw = pack('VCVVVv', 123, $type->value, 1, 19 + strlen($body), $next, $flags) . $body;
        return (new EventDecoder(Checksum::NONE))->decode($raw);
    }

    private static function query(int $end, string $sql = 'DROP TABLE other.t'): Event
    {
        return self::event(EventType::QUERY, pack('VVCvv', 1, 0, 4, 0, 0) . "test\0" . $sql, $end);
    }

    private function consume(iterable $events): void
    {
        $this->session->run($this->initial, $events, $this->store, static function (): void {
            self::fail('空事务、心跳和轮转不能交付');
        });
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
        $this->consume([
            self::event(EventType::ROTATE, pack('P', 157) . 'log.1', 0, 32),
            self::query(300),
            self::event(EventType::ROTATE, pack('P', 27) . 'log.2', 360),
            self::event(EventType::ROTATE, pack('P', 27) . 'log.2', 0, 32),
        ]);
        self::assertSame([27], $this->writes());
        self::assertSame('log.2', $this->store->load()->file);
        self::assertSame(123, $this->store->load()->eventTimestamp);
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
