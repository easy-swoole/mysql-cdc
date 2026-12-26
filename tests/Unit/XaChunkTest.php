<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Buffer\EventCodec;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType as ChangeType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Runtime\SubscriptionMonitor;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;
use EasySwoole\MysqlCdc\Storage\XaStore;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionMetadata;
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
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $this->base = $this->store->load();
        $this->db = new PDO('sqlite:' . $this->store->path);
    }

    private function prepare(): array
    {
        return [$this->query('XA START ' . self::XID), ...$this->insert('t', 1),
            ...$this->insert('t', 2), ...$this->insert('t', 3),
            $this->query('XA END ' . self::XID), $this->xaPrepare('a')];
    }

    public function testSpillAndDeliveryAreCountedPerPhysicalGroup(): void
    {
        $monitor = new SubscriptionMonitor();
        $session = new SubscriptionSession(monitor: $monitor, buffer: new BufferOptions(1));
        $input = [...$this->prepare(), $this->query('XA ROLLBACK ' . self::XID),
            $this->query('XA COMMIT ' . self::XID)];
        $ref = null;
        $session->subscribe($this->base, $input, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use ($monitor, &$ref): void {
                $state = $monitor->snapshot();
                self::assertSame(1, $state->getProcessedTransactions());
                self::assertSame(1, $state->getSpilledTransactions());
                self::assertSame(0, $state->getDeliveredTransactions());
                self::assertTrue($tx->isRolledBack());
                $ref = \WeakReference::create($tx->getEvents());
            }, static fn() => true));
        self::assertInstanceOf(\WeakReference::class, $ref);
        self::assertNull($ref->get());
        $state = $monitor->snapshot();
        self::assertSame(3, $state->getProcessedTransactions());
        self::assertSame(2, $state->getSpilledTransactions());
        self::assertSame(1, $state->getDeliveredTransactions());
        self::assertSame(3, $state->getDeliveredRows());
    }

    private function save(): Checkpoint
    {
        (new SubscriptionSession(buffer: new BufferOptions(1)))->subscribe($this->base, $this->prepare(),
            $this->store, new SubscriptionOptions(static fn() => self::fail('准备段不能交付')));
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
        $batch[] = $this->xaPrepare('b');
        (new SubscriptionSession(buffer: new BufferOptions(1)))->subscribe($this->base,
            [...$batch, ...$this->prepare(), $this->query("XA COMMIT X'62',X'',1")], $this->store);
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
            $this->session->subscribe($before, [$this->query('XA COMMIT ' . self::XID)], $this->store,
                new SubscriptionOptions(static function (Transaction $tx) use (&$count): void {
                    $count = count($tx->getEvents());
                }));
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

    /** S405。准备时每行一块，重启后提高预算，同一历史结构只保留一个对象。 */
    #[TestWith([['a']])]
    #[TestWith([['a', 'b']])]
    public function testRestoreSharesEnumSchemasAcrossSingleRowChunks(array $names): void
    {
        $input = [];
        foreach ($names as $name) {
            $members = implode(',', array_map(static fn(int $i) => "'{$name}{$i}'", range(1, 512)));
            $input[] = $this->query("CREATE TABLE {$name} (id INT PRIMARY KEY, kind ENUM({$members}) NOT NULL)");
        }
        $input[] = $this->query('XA START ' . self::XID);
        for ($i = 0; $i < 512; ++$i) {
            $name = $names[$i % count($names)];
            // INT 和双字节 ENUM，序号跨过 255。
            $map = pack('Vvv', 1, 0, 1) . "\4test\0\1{$name}\0\2\3\xfe\2\xf7\2\0";
            $input[] = $this->nextEvent(EventType::TABLE_MAP, $map);
            $input[] = $this->nextEvent(EventType::WRITE_ROWS, pack('VvvvCCCVv', 1, 0, 1, 2, 2, 3, 0, $i, $i + 1));
        }
        $input[] = $this->query('XA END ' . self::XID);
        $input[] = $this->xaPrepare('a');
        (new SubscriptionSession(buffer: new BufferOptions(1)))->subscribe($this->base, $input, $this->store);
        $this->store->close();
        self::assertSame(512, $this->blocks());

        $rows = null;
        $this->session->subscribe($this->store->load(), [$this->query('XA COMMIT ' . self::XID)], $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$rows): void {
                $rows = $tx->getEvents();
            }));
        self::assertCount(512, $rows);
        self::assertFalse($rows->isFileBacked());
        $tables = [];
        foreach ($rows as $i => $event) {
            $name = $names[$i % count($names)];
            self::assertSame($name, $event->getTable());
            self::assertSame(['id' => $i, 'kind' => $name . ($i + 1)], $event->getAfter());
            $tables[$name] ??= $event->getSchema();
            self::assertSame($tables[$name], $event->getSchema());
        }
        foreach ($tables as $name => $table) {
            self::assertSame($name . '512', $table->columns()[1]->columnType->members[511]);
        }
    }

    #[TestWith(['COMMIT', 1])]
    #[TestWith(['ROLLBACK', 1])]
    #[TestWith(['COMMIT', 512])] // 首块留在内存，第二块触发落盘。
    public function testTerminalDeliveryOutlivesSqliteRecords(string $decision, int $bytes): void
    {
        $start = $this->save();
        $original = $this->db->query('SELECT payload FROM cdc_xa_chunk ORDER BY sequence')->fetchAll(PDO::FETCH_COLUMN);
        $pending = $this->store->pendingXa()[0];
        self::assertSame(3, $pending['event_count']);
        self::assertSame($this->db->query('SELECT length(payload) + (SELECT sum(length(payload))
            FROM cdc_xa_chunk) FROM cdc_xa_transaction')->fetchColumn(), $pending['payload_bytes']);
        $seen = [];
        (new SubscriptionSession(buffer: new BufferOptions($bytes)))->subscribe($start,
            [$this->query('XA ' . $decision . ' ' . self::XID)], $this->store,
            new SubscriptionOptions(function (Transaction $tx) use (&$seen): void {
                self::assertSame(3, $this->blocks());
                $seen[] = $tx;
            }));
        self::assertSame(0, $this->blocks());
        self::assertSame([], $this->store->pendingXa());
        self::assertCount(1, $seen);
        self::assertSame($decision === 'ROLLBACK', $seen[0]->isRolledBack());
        $actual = iterator_to_array($seen[0]->getEvents()->blocks(), false);
        self::assertCount(3, $actual);
        if ($bytes === 512) {
            // 首块从内存写出时重新分配表对象编号，核对还原的完整事件。
            $decoder = new EventCodec();
            self::assertEquals($decoder->decode(array_shift($original)), $decoder->decode(array_shift($actual)));
        }
        self::assertSame($original, $actual);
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
            (new SubscriptionSession(buffer: new BufferOptions(1)))->subscribe($start,
                [$this->query('XA COMMIT ' . self::XID)], $this->store,
                new SubscriptionOptions(static fn() => self::fail('损坏不能交付'), static fn() => self::fail('损坏不能跳过')));
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::INVALID_XA, $error->reason);
        }
        self::assertEquals($start, $this->store->load());
        self::assertSame($count, $this->blocks());
        self::assertCount(1, $this->store->pendingXa());
    }

    /** S215、S216。继承的准备段逐块校验，跳转终态没有事件文件。 */
    #[TestWith(['COMMIT', false])]
    #[TestWith(['ROLLBACK', false])]
    #[TestWith(['COMMIT', true])]
    public function testSeekValidatesWithoutEventFile(string $decision, bool $damaged): void
    {
        $start = $this->save();
        if ($damaged) {
            $this->db->exec('DELETE FROM cdc_xa_chunk WHERE sequence=1');
        }
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $end = $this->query('XA ' . $decision . ' ' . self::XID);
            $session = new SubscriptionSession(buffer: new BufferOptions(1, $stage->path . '/missing'));
            $tracker = $session->seek($start, [$end], $stage, static fn() => self::fail('损坏不能跳过'));
            self::assertFalse($damaged);
            $next = $stage->stagedCheckpoint($start, $tracker->freeze(self::FILE, $this->position));
            $stage->close();
            self::assertSame(3, $this->blocks());
            $this->store->publish($start, $next, $stage->path);
            self::assertSame(0, $this->blocks());
            self::assertSame([], $this->store->pendingXa());
            self::assertEquals($next, $this->store->load());
            self::assertSame($start->tables, $next->tables);
        } catch (CheckpointException $error) {
            self::assertTrue($damaged);
            self::assertSame(CheckpointError::INVALID_XA, $error->reason);
            self::assertEquals($start, $this->store->load());
            self::assertCount(1, $this->store->pendingXa());
        } finally {
            $stage->close();
            $lock->release();
            unlink($this->store->path . '.lock');
        }
    }

    /** S209。首块为旧配置允许的缺列镜像，后续块仍须完整校验。 */
    #[TestWith([false, false])]
    #[TestWith([true, false])]
    #[TestWith([false, true])]
    #[TestWith([true, true])]
    public function testPartialImageNeverMasksBrokenTail(bool $broken, bool $seek): void
    {
        $table = StartupSnapshot::from($this->base)->repository()->getTable('test', 't');
        $buffer = new EventBuffer(new BufferOptions(1));
        foreach ([[], ['id' => 2], ['id' => 3]] as $image) {
            $buffer->append(Event::dml(ChangeType::INSERT, 'test', 't', $table, null, $image, 1, null));
        }
        XaStore::prepare($this->db, new Transaction(new TransactionMetadata(null, null, 1, 'source', self::FILE, 4, $this->position, 1),
            $buffer->finish(), [], XaPhase::PREPARE, self::XID));
        if ($broken) {
            $this->db->exec("UPDATE cdc_xa_chunk SET payload = X'00' WHERE sequence=2");
        }
        $end = $this->query('XA COMMIT ' . self::XID);
        $reject = static fn() => self::fail('不能交付或授权跳过');
        $store = $this->store;
        if ($seek) {
            $lock = new SubscriptionLock($store->path);
            $store = new CheckpointStore($lock->createWorkFile());
            $store->stage($this->store->path);
        }
        try {
            $session = new SubscriptionSession(buffer: new BufferOptions(1));
            if ($seek) {
                $session->seek($this->base, [$end], $store, $reject);
            } else {
                $session->subscribe($this->base, [$end], $store, new SubscriptionOptions($reject, $reject));
            }
            self::fail('严格模式必须中止');
        } catch (CheckpointException $error) {
            self::assertTrue($broken);
            self::assertSame(CheckpointError::INVALID_XA, $error->reason);
        } catch (BinlogException $error) {
            self::assertFalse($broken);
            self::assertStringContainsString('test.t 行镜像不完整', $error->getMessage());
        } finally {
            if ($seek) {
                $store->close();
                $lock->release();
                unlink($this->store->path . '.lock');
            }
        }
        $this->store->close();
        self::assertEquals($this->base, $this->store->load());
        self::assertSame(3, $this->blocks());
        if (!$broken) {
            (new SubscriptionSession(allowPartialRowImages: true, buffer: new BufferOptions(1)))
                ->subscribe($this->base, [$end], $this->store,
                new SubscriptionOptions(static function (Transaction $tx): void {
                    self::assertSame([], $tx->getEvents()[0]->getAfter());
                    self::assertSame(['id' => 3], $tx->getEvents()[2]->getAfter());
                }));
            self::assertSame(0, $this->blocks());
        }
    }

    public function testPrepareAndConfirmationAreAtomic(): void
    {
        $session = new SubscriptionSession(buffer: new BufferOptions(1));
        $input = $this->prepare();
        $this->db->exec("CREATE TRIGGER abort_block BEFORE INSERT ON cdc_xa_chunk WHEN NEW.sequence=1
            BEGIN SELECT RAISE(ABORT, 'no space'); END");
        try {
            $session->subscribe($this->base, $input, $this->store);
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
        }
        self::assertSame(0, $this->blocks());
        self::assertSame([], $this->store->pendingXa());
        self::assertEquals($this->base, $this->store->load());
        $this->db->exec('DROP TRIGGER abort_block');
        $session->subscribe($this->base, $input, $this->store);
        $start = $this->store->load();
        $this->db->exec("CREATE TRIGGER abort_confirm BEFORE UPDATE ON cdc_checkpoint
            BEGIN SELECT RAISE(ABORT, 'no space'); END");
        try {
            $session->subscribe($start, [$this->query('XA COMMIT ' . self::XID)], $this->store);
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

    public function testMissingBranchAndEmptyBranchHaveDistinctConfirmationPaths(): void
    {
        $monitor = new SubscriptionMonitor();
        $session = new SubscriptionSession(monitor: $monitor);
        $missing = [];
        $input = [$this->query('XA START ' . self::XID), $this->query('XA END ' . self::XID),
            $this->xaPrepare('a'),
            $this->query("XA COMMIT X'62',X'',1"), $this->query('XA ROLLBACK ' . self::XID)];
        $session->subscribe($this->base, $input, $this->store,
            new SubscriptionOptions(static fn() => self::fail('零行不交付'), function (Transaction $tx) use (&$missing): bool {
                $missing[] = $tx->getXaId();
                self::assertSame(self::XID, $this->store->pendingXa()[0]['xid']);
                return true;
            }));
        self::assertSame(["X'62',X'',1"], $missing);
        self::assertSame([], $this->store->pendingXa());
        self::assertSame($this->position, $this->store->load()->position);
        self::assertSame(3, $monitor->snapshot()->getProcessedTransactions());
        self::assertSame(0, $monitor->snapshot()->getDeliveredTransactions());
    }
}
