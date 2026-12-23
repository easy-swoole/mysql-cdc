<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\PreviousGtids;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;

final class SeekTest extends SubscriptionTestCase
{
    protected function tearDown(): void
    {
        if (is_file($this->store->path . '.lock')) {
            unlink($this->store->path . '.lock');
        }
        parent::tearDown();
    }

    #[TestWith([''])]
    #[TestWith(['blue'])]
    public function testPreviousGtidsUseTagAndHalfOpenIntervals(string $tag): void
    {
        $uuid = '11111111-1111-1111-1111-111111111111';
        $prefix = $uuid . ($tag ? ":{$tag}" : '');
        $head = $tag ? "\1\1\0\0\0\0\0\1" : pack('P', 1);
        $body = $head . str_repeat("\x11", 16) . ($tag ? chr(strlen($tag) << 1) . strtoupper($tag) : '')
            . pack('P*', 2, 1, 100, 150, 200);
        $event = $this->nextEvent(EventType::PREVIOUS_GTIDS, $body);
        self::assertTrue(PreviousGtids::contains($event, GtidIdentifier::parse("{$prefix}:1")));
        self::assertFalse(PreviousGtids::contains($event, GtidIdentifier::parse("{$prefix}:100")));
        self::assertTrue(PreviousGtids::contains($event, GtidIdentifier::parse("{$prefix}:150")));
        self::assertFalse(PreviousGtids::contains($event, GtidIdentifier::parse("{$prefix}:200")));
        self::assertFalse(PreviousGtids::contains($event, GtidIdentifier::parse("{$uuid}:red:150")));
        self::assertNull(PreviousGtids::contains($this->nextEvent(EventType::PREVIOUS_GTIDS, substr($body, 0, -1)), GtidIdentifier::parse("{$prefix}:1")));
    }

    public function testInvalidSetsCannotPruneEvenAfterEarlierMatch(): void
    {
        $target = GtidIdentifier::parse('11111111-1111-1111-1111-111111111111:2');
        $sid = str_repeat("\x11", 16);
        $entry = $sid . pack('P*', 1, 1, 4);
        foreach ([
            pack('P', 1) . $sid . pack('P*', 1, 0, 4),
            pack('P', 1) . $sid . pack('P*', 1, 4, 4),
            pack('P', 1) . $sid . pack('P*', 2, 1, 4, 3, 5),
            pack('P', 2) . $entry . $entry,
            "\1\1\0\0\0\0\0\1" . $sid . "\2!" . pack('P*', 1, 1, 4),
            pack('P', 1) . $entry . "\0",
        ] as $bytes) {
            self::assertNull(PreviousGtids::contains($this->nextEvent(EventType::PREVIOUS_GTIDS, $bytes), $target));
        }
    }

    private function prepare(string $name, int $id): array
    {
        $xid = "X'" . bin2hex($name) . "',X'',1";
        return [$this->query("XA START {$xid}"), ...$this->insert('t', $id), $this->query("XA END {$xid}"),
            $this->nextEvent(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . $name)];
    }

    public function testWorkFileSkipsOrdinaryProgressButKeepsLastTimestamp(): void
    {
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $base = $this->store->load();
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage(StartupSnapshot::from($base), $this->store->path);
            $db = new PDO('sqlite:' . $stage->path);
            $db->exec('CREATE TABLE updates (pos INTEGER);
                CREATE TRIGGER track AFTER UPDATE ON cdc_checkpoint
                BEGIN INSERT INTO updates VALUES (new.binlog_position); END');
            $rows = (function () {
                for ($i = 1; $i <= 1001; ++$i) {
                    yield $this->query('BEGIN');
                    yield from $this->insert('t', $i);
                    yield $this->query('COMMIT');
                    yield $this->query();
                }
            })();
            $session = new SubscriptionSession();
            $progress = $session->run($base, $rows, $stage, null);
            self::assertSame(123, $progress->timestamp());
            self::assertSame(0, $db->query('SELECT COUNT(*) FROM updates')->fetchColumn());
            $this->position = $base->position;
            $ddl = $this->query('CREATE TABLE u (v INT)');
            $prepare = $this->prepare('a', 1);
            $prepared = $this->position;
            $end = $this->query("XA COMMIT X'61',X'',1");
            $events = [$ddl, ...$prepare, $end, $this->query('BEGIN'), ...$this->insert('t', 2)];
            $last = $this->query('COMMIT');
            $events[] = (new EventDecoder(Checksum::NONE))->decode(pack('V', 456) . substr($last->raw, 4));
            self::assertSame(456, (new SubscriptionSession())->run($base, $events, $stage, null)->timestamp());
            self::assertSame([$ddl->nextPosition, $prepared, $end->nextPosition],
                $db->query('SELECT pos FROM updates ORDER BY rowid')->fetchAll(PDO::FETCH_COLUMN));
            self::assertArrayHasKey('u', $stage->load()->tables);
            self::assertSame([], $stage->pendingXa());
            self::assertEquals($base, $this->store->load());
        } finally {
            unset($db);
            $stage->close();
            $lock->release();
        }
    }

    public function testRefreshKeepsPreparedColumnNamesAndSql(): void
    {
        // 先取得 amount 的快照，模拟从源端单独采集的结构。
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (amount INT)')], $this->store, null);
        $fresh = $this->store->load();
        (new SubscriptionSession())->run($fresh, [
            $this->query('ALTER TABLE t RENAME COLUMN amount TO price'), ...$this->prepare('a', 11),
        ], $this->store, null);
        $old = $this->store->load();
        $pending = $this->store->pendingXa();
        $updated = $this->store->refreshSchema($old, $fresh)->checkpoint;
        $this->store->close();
        self::assertEquals($updated, $this->store->load());
        self::assertSame($old->position, $updated->position);
        self::assertSame($old->lastGtid, $updated->lastGtid);
        self::assertSame($pending, $this->store->pendingXa());
        $rows = [];
        (new SubscriptionSession())->run($updated, [
            $this->query("XA COMMIT X'61',X'',1"), $this->query('BEGIN'),
            ...$this->insert('t', 22), $this->query('COMMIT'),
        ], $this->store, static function (Transaction $tx) use (&$rows): void {
            $row = $tx->getEvents()[0];
            $rows[] = [$row->getAfter(), $row->toSql()->toPlainText()];
        });
        self::assertSame([
            [['price' => 11], 'INSERT INTO `test`.`t` (`price`) VALUES (11)'],
            [['amount' => 22], 'INSERT INTO `test`.`t` (`amount`) VALUES (22)'],
        ], $rows);
        self::assertSame([], $this->store->pendingXa());
    }

    public function testPublishRollsBackAllChangesAndNeverCopiesUnchangedXa(): void
    {
        $base = $this->initial;
        (new SubscriptionSession())->run($base, [$this->query('CREATE TABLE t (id INT)'),
            ...$this->prepare('a', 1), ...$this->prepare('b', 2)], $this->store, null);
        $base = $this->store->load();
        $pending = $this->store->pendingXa();
        $lock = new SubscriptionLock($this->store->path);
        $work = $lock->createWorkFile();
        $stage = new CheckpointStore($work);
        try {
            $stage->stage(StartupSnapshot::from($base), $this->store->path);
            self::assertSame([], $stage->pendingXa());
            (new SubscriptionSession())->run($base, [
                $this->query("XA COMMIT X'61',X'',1"), ...$this->prepare('a', 3),
                $this->query("XA ROLLBACK X'61',X'',1"), ...$this->prepare('a', 4),
                ...$this->prepare('c', 5), $this->query("XA COMMIT X'63',X'',1"),
                $this->query('CREATE TABLE u (n INT)'),
            ], $stage, null);
            $next = $stage->load();
            self::assertSame(["X'61',X'',1"], array_column($stage->pendingXa(), 'xid'));
            $stage->close();
            $db = new PDO('sqlite:' . $this->store->path);
            $oldBlocks = $db->query('SELECT * FROM cdc_xa_chunk ORDER BY xid')->fetchAll(PDO::FETCH_ASSOC);
            self::assertCount(2, $oldBlocks);
            $db->exec("CREATE TRIGGER reject BEFORE INSERT ON cdc_xa_chunk
                BEGIN SELECT RAISE(ABORT,'publish'); END");
            try {
                $this->store->publish($base, $next, $work);
                self::fail();
            } catch (CheckpointException $e) {
                self::assertSame(CheckpointError::STORAGE_ERROR, $e->reason);
            }
            self::assertEquals($base, $this->store->load());
            self::assertSame($pending, $this->store->pendingXa());
            self::assertSame($oldBlocks, $db->query('SELECT * FROM cdc_xa_chunk ORDER BY xid')->fetchAll(PDO::FETCH_ASSOC));
            $db->exec('DROP TRIGGER reject');
            $this->store->publish($base, $next, $work);
            self::assertSame(["X'62',X'',1", "X'61',X'',1"], array_column($this->store->pendingXa(), 'xid'));
            self::assertSame(["X'61',X'',1", "X'62',X'',1"],
                $db->query('SELECT xid FROM cdc_xa_chunk ORDER BY xid')->fetchAll(PDO::FETCH_COLUMN));
            self::assertSame($oldBlocks[1], $db->query('SELECT * FROM cdc_xa_chunk ORDER BY xid DESC LIMIT 1')
                ->fetch(PDO::FETCH_ASSOC));
            self::assertSame($next->position, $this->store->load()->position);
            self::assertArrayHasKey('u', $this->store->load()->tables);
            $seen = [];
            (new SubscriptionSession())->run($this->store->load(), [
                $this->query("XA COMMIT X'61',X'',1"), $this->query("XA COMMIT X'62',X'',1"),
            ], $this->store, static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->getEvents()[0]->getAfter()['id'];
            });
            self::assertSame([4, 2], $seen);
        } finally {
            $stage->close();
            $lock->release();
        }
        self::assertFileDoesNotExist($work);
    }

    public function testFailedCleanupPreservesRegistrationAndPublishedState(): void
    {
        $path = $this->store->path;
        $lock = new SubscriptionLock($path);
        $work = $lock->createWorkFile();
        $stage = new CheckpointStore($work);
        $stage->stage(StartupSnapshot::from($this->initial), $path);
        (new SubscriptionSession())->run($this->initial, [$this->query('CREATE TABLE t (id INT)')], $stage, null);
        $published = $stage->load();
        $stage->close();
        $this->store->publish($this->initial, $published, $work);
        // 用目录模拟无法删除的工作库附属文件，避免依赖测试进程的权限。
        mkdir($work . '-journal');
        try {
            $lock->release();
            self::assertEquals($published, $this->store->load());
            $next = new SubscriptionLock($path);
            try {
                $next->createWorkFile();
                self::fail('不能覆盖未清理的登记');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
            } finally {
                $next->release();
            }
            self::assertSame($work, $path . file_get_contents($path . '.lock'));
        } finally {
            rmdir($work . '-journal');
            (new SubscriptionLock($path))->release();
        }
        self::assertFileDoesNotExist($work);
        self::assertSame('', file_get_contents($path . '.lock'));
    }

    public function testInterruptedWorkFileCleanedOnlyByNextLockHolder(): void
    {
        $lock = new SubscriptionLock($this->store->path);
        $work = $lock->createWorkFile();
        unset($lock);
        self::assertFileExists($work);
        $next = new SubscriptionLock($this->store->path);
        $next->release();
        self::assertFileDoesNotExist($work);
    }
}
