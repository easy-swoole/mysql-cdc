<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use PDO;
use PHPUnit\Framework\TestCase;

abstract class SubscriptionTestCase extends TestCase
{
    protected const DATABASE = 'test';
    protected const FILE = 'log.1';

    protected int $position = 157;
    protected CheckpointStore $store;
    protected Checkpoint $initial;
    protected SubscriptionSession $session;
    protected bool $stopping = false;

    protected function setUp(): void
    {
        $this->session = new SubscriptionSession(stopping: fn() => $this->stopping);
        $this->store = new CheckpointStore(tempnam(sys_get_temp_dir(), 'cdc-session-'));
        $this->initial = new Checkpoint('source', static::DATABASE, static::FILE, $this->position, [],
            ['collation' => 'utf8mb4_0900_ai_ci', 'tables' => []], 0);
        $this->store->initialize($this->initial);
        $this->trackPositions();
    }

    protected function trackPositions(): void
    {
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec('CREATE TABLE IF NOT EXISTS writes (pos INTEGER);
            DELETE FROM writes;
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

    protected function writes(): array
    {
        $db = new PDO('sqlite:' . $this->store->path);
        return $db->query('SELECT pos FROM writes ORDER BY rowid')->fetchAll(PDO::FETCH_COLUMN);
    }

    protected static function event(EventType $type, string $body, int $next, int $flags = 0): Event
    {
        $raw = pack('VCVVVv', 123, $type->value, 1, 19 + strlen($body), $next, $flags) . $body;
        return (new EventDecoder(Checksum::NONE))->decode($raw);
    }

    /** 物理事件按原始报文长度连续排列，心跳和人为断档单独构造。 */
    protected function nextEvent(EventType $type, string $body): Event
    {
        $this->position += Event::HEADER_LENGTH + strlen($body);
        return self::event($type, $body, $this->position);
    }

    protected function query(string $sql = 'DROP TABLE other.t'): Event
    {
        return $this->nextEvent(EventType::QUERY, pack('VVCvv', 1, 0, 4, 0, 0) . "test\0" . $sql);
    }

    protected function xaPrepare(string $gtrid, string $bqual = '', int $formatId = 1): Event
    {
        return $this->nextEvent(EventType::XA_PREPARE,
            pack('CVVV', 0, $formatId, strlen($gtrid), strlen($bqual)) . $gtrid . $bqual);
    }

    protected function insert(string $table, int $id, string $database = 'test'): array
    {
        $map = pack('Vvv', 1, 0, 1) . chr(strlen($database)) . $database . "\0"
            . chr(strlen($table)) . $table . "\0\x01\x03\x00\x01";
        $row = pack('VvvvCCCV', 1, 0, 1, 2, 1, 1, 0, $id);
        return [$this->nextEvent(EventType::TABLE_MAP, $map), $this->nextEvent(EventType::WRITE_ROWS, $row)];
    }

    protected function consume(iterable $events): void
    {
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(static function (): void {
                self::fail('空事务、心跳和轮转不能交付');
            }));
    }
}
