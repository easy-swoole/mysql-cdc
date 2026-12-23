<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;
use EasySwoole\MysqlCdc\Storage\BufferOptions;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;

final class XaChunkTest extends SubscriptionTestCase
{
    private const XID = "X'61',X'',1";
    private Checkpoint $base;
    private PDO $db;

    protected function setUp(): void
    {
        parent::setUp();
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $this->base = $this->store->load();
        $this->db = new PDO('sqlite:' . $this->store->path);
    }

    private function prepare(): array
    {
        return [$this->query('XA START ' . self::XID), ...$this->insert('t', 1),
            ...$this->insert('t', 2), ...$this->insert('t', 3),
            $this->query('XA END ' . self::XID), $this->nextEvent(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . 'a')];
    }

    private function save(): Checkpoint
    {
        (new SubscriptionSession(buffer: new BufferOptions(1)))->run($this->base, $this->prepare(),
            $this->store, static fn() => self::fail('准备段不能交付'));
        $this->store->close();
        self::assertSame(3, $this->blocks());
        return $this->store->load();
    }

    /** S162。删除较大的 A 后手动回收空闲页，B 的块和确认位置必须保留。 */
    public function testVacuumAndRestorePending(): void
    {
        $cdc = new MysqlCdc(new Config(['sqlitePath' => $this->store->path]));
        $batch = [$this->query("XA START X'62',X'',1")];
        for ($id = 0; $id < 120; ++$id) {
            array_push($batch, ...$this->insert('t', $id));
        }
        $batch[] = $this->query("XA END X'62',X'',1");
        $batch[] = $this->nextEvent(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . 'b');
        (new SubscriptionSession(buffer: new BufferOptions(1)))->run($this->base,
            [...$batch, ...$this->prepare(), $this->query("XA COMMIT X'62',X'',1")], $this->store, null);
        $this->store->close();
        $before = $cdc->getCheckpoint();
        $xa = $cdc->getPendingXaTransactions();
        $pages = $this->db->query('PRAGMA freelist_count')->fetchColumn();
        self::assertGreaterThan(0, $pages);
        try {
            $lock = new SubscriptionLock($this->store->path);
            try {
                $cdc->vacuum();
                self::fail();
            } catch (SubscriptionLockedException) {
                self::assertEquals($before, $cdc->getCheckpoint());
            } finally {
                $lock->release();
            }
            $cdc->vacuum();
            self::assertLessThan($pages, $this->db->query('PRAGMA freelist_count')->fetchColumn());
            self::assertEquals($before, $cdc->getCheckpoint());
            self::assertSame($xa, $cdc->getPendingXaTransactions());
            self::assertSame(3, $this->blocks());
            $this->session->run($before, [$this->query('XA COMMIT ' . self::XID)], $this->store,
                static function (Transaction $tx) use (&$count): void {
                    $count = count($tx->getEvents());
                });
            self::assertSame(3, $count);
            self::assertSame([], $cdc->getPendingXaTransactions());
            $cdc->clear();
            $cdc->vacuum();
            self::assertNull($cdc->getCheckpoint());
        } finally {
            @unlink($this->store->path . '.lock');
        }
    }

    public function testVacuumWithoutDatabaseAndWithBrokenFile(): void
    {
        $path = $this->store->path . '.other';
        $cdc = new MysqlCdc(new Config(['sqlitePath' => $path]));
        try {
            $cdc->vacuum();
            self::assertFileDoesNotExist($path);
            file_put_contents($path, 'broken database');
            try {
                $cdc->vacuum();
                self::fail();
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
            }
            unlink($path);
            $cdc->vacuum();
            self::assertFileDoesNotExist($path);
        } finally {
            @unlink($path);
            @unlink($path . '.lock');
        }
    }

    private function blocks(): int
    {
        return $this->db->query('SELECT COUNT(*) FROM cdc_xa_chunk')->fetchColumn();
    }

    #[TestWith(['COMMIT'])]
    #[TestWith(['ROLLBACK'])]
    public function testTerminalDeliveryOutlivesSqliteRecords(string $decision): void
    {
        $start = $this->save();
        $pending = $this->store->pendingXa()[0];
        self::assertSame(3, $pending['event_count']);
        self::assertSame($this->db->query('SELECT length(payload) + (SELECT sum(length(payload))
            FROM cdc_xa_chunk) FROM cdc_xa_transaction')->fetchColumn(), $pending['payload_bytes']);
        $seen = [];
        (new SubscriptionSession(buffer: new BufferOptions(1)))->run($start,
            [$this->query('XA ' . $decision . ' ' . self::XID)], $this->store,
            function (Transaction $tx) use (&$seen): void {
                self::assertSame(3, $this->blocks());
                $seen[] = $tx;
            });
        self::assertSame(0, $this->blocks());
        self::assertSame([], $this->store->pendingXa());
        self::assertCount(1, $seen);
        self::assertSame($decision === 'ROLLBACK', $seen[0]->isRolledBack());
        $ids = [];
        foreach ($seen[0]->getEvents() as $event) {
            $ids[] = $event->getAfter()['id'];
        }
        self::assertSame([1, 2, 3], $ids);
        self::assertSame(3, $seen[0]->toBackEvents()[0]->getBefore()['id']);
    }

    #[TestWith(['DELETE FROM cdc_xa_chunk WHERE sequence=1'])]
    #[TestWith(["UPDATE cdc_xa_chunk SET payload=X'ff' WHERE sequence=2"])]
    #[TestWith(['UPDATE cdc_xa_chunk SET sequence=9 WHERE sequence=2'])]
    #[TestWith(['UPDATE cdc_xa_chunk SET payload=(SELECT payload FROM cdc_xa_chunk WHERE sequence=0) WHERE sequence=2'])]
    public function testBrokenChunkCannotReachCallback(string $damage): void
    {
        $start = $this->save();
        $this->db->exec($damage);
        $count = $this->blocks();
        try {
            (new SubscriptionSession(buffer: new BufferOptions(1)))->run($start,
                [$this->query('XA COMMIT ' . self::XID)], $this->store, static fn() => self::fail('损坏不能交付'),
                static fn() => self::fail('损坏不能跳过'));
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::INVALID_XA, $error->reason);
        }
        self::assertEquals($start, $this->store->load());
        self::assertSame($count, $this->blocks());
        self::assertCount(1, $this->store->pendingXa());
    }

    public function testPrepareAndConfirmationAreAtomic(): void
    {
        $session = new SubscriptionSession(buffer: new BufferOptions(1));
        $input = $this->prepare();
        $this->db->exec("CREATE TRIGGER abort_block BEFORE INSERT ON cdc_xa_chunk WHEN NEW.sequence=1
            BEGIN SELECT RAISE(ABORT, 'no space'); END");
        try {
            $session->run($this->base, $input, $this->store, null);
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
        }
        self::assertSame(0, $this->blocks());
        self::assertSame([], $this->store->pendingXa());
        self::assertEquals($this->base, $this->store->load());
        $this->db->exec('DROP TRIGGER abort_block');
        $session->run($this->base, $input, $this->store, null);
        $start = $this->store->load();
        $this->db->exec("CREATE TRIGGER abort_confirm BEFORE UPDATE ON cdc_checkpoint
            BEGIN SELECT RAISE(ABORT, 'no space'); END");
        try {
            $session->run($start, [$this->query('XA COMMIT ' . self::XID)], $this->store, null);
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
        }
        self::assertSame(3, $this->blocks());
        self::assertCount(1, $this->store->pendingXa());
        self::assertEquals($start, $this->store->load());
        $this->store->forgetPendingXa(self::XID);
        self::assertSame(0, $this->blocks());
        self::assertEquals($start, $this->store->load());
    }

    public function testResetAndClearRemoveAllChunks(): void
    {
        $this->save();
        $this->store->initialize($this->base, true);
        self::assertSame(0, $this->blocks());
        $this->position = $this->base->position;
        $this->save();
        $this->store->clear();
        self::assertSame(0, $this->db->query("SELECT count(*) FROM sqlite_master
            WHERE name IN ('cdc_xa_chunk','cdc_xa_transaction','cdc_xa_delete')")->fetchColumn());
    }
}
