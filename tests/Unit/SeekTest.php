<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidBoundary;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\Gtid\PreviousGtids;
use EasySwoole\MysqlCdc\Binlog\SeekTarget;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;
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
            $this->xaPrepare($name)];
    }

    private function rejectSchemaWrites(): void
    {
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec("CREATE TRIGGER reject_header BEFORE UPDATE OF schema_json ON cdc_checkpoint
            BEGIN SELECT RAISE(ABORT,'不应改写正式结构头'); END");
        foreach (['INSERT', 'DELETE', 'UPDATE'] as $action) {
            $db->exec("CREATE TRIGGER reject_{$action} BEFORE {$action} ON cdc_schema
                BEGIN SELECT RAISE(ABORT,'不应改写正式表结构'); END");
        }
    }

    /** S213。没有 DDL 时既不创建工作结构表，又能独立发布最后完整进度。 */
    public function testPublishDmlWithoutCopyingSchema(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $table = $this->store->load();
        $uuid = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';
        $base = new Checkpoint('source', 'test', self::FILE, $table->position, $table->tables, $table->schemaMetadata,
            0, gtidSet: $uuid . ':1', sourceAddress: ['host' => 'a', 'port' => 3306]);
        $this->store->initialize($base, true);
        $this->rejectSchemaWrites();
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $events = (function () {
                $sid = "\0" . str_repeat("\xaa", 16);
                for ($i = 1; $i <= 1001; ++$i) {
                    yield $this->nextEvent(EventType::GTID, $sid . pack('P', $i + 1));
                    yield $this->query('BEGIN');
                    yield from $this->insert('t', $i);
                    yield $this->query('COMMIT');
                }
                yield $this->nextEvent(EventType::GTID, $sid . pack('P', 1003));
                yield $this->query('ALTER TABLE other.t ADD n INT');
            })();
            $tracker = (new SubscriptionSession())->seek($base, $events, $stage);
            $next = $stage->stagedCheckpoint($base, $tracker->freeze(self::FILE, $this->position));
            $stage->close();
            $db = new PDO('sqlite:' . $stage->path);
            self::assertSame(0, $db->query("SELECT COUNT(*) FROM sqlite_master WHERE name='cdc_schema_delta'")->fetchColumn());
            $this->store->publish($base, $next, $stage->path);
            $this->store->close();
            self::assertEquals($next, $this->store->load());
            self::assertSame($base->tables, $next->tables);
            self::assertSame($base->schemaMetadata, $next->schemaMetadata);
            self::assertSame(123, $next->eventTimestamp);
            self::assertSame($uuid . ':1003', $next->lastGtid);
            self::assertSame($uuid . ':1-1003', $next->gtidSet);
            self::assertSame($this->position, $next->position);
        } finally {
            unset($db);
            $stage->close();
            $lock->release();
        }
    }

    /** S366。目标组的 DROP 只复核边界。纯索引前缀不建结构表，混合 ALTER 才写入增量。 */
    #[TestWith([false])]
    #[TestWith([true])]
    #[TestWith([true, true])]
    public function testIndexPrefixBeforeTarget(bool $mixed, bool $truncated = false): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $base = $this->store->load();
        if (!$mixed) {
            $this->rejectSchemaWrites();
        }
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $db = new PDO('sqlite:' . $stage->path);
            $prefix = $this->query('ALTER TABLE t ADD INDEX ix(id)');
            $change = $mixed ? $this->query('ALTER TABLE t DROP INDEX ix, ADD COLUMN amount INT') : null;
            $start = $this->position;
            // 无校验和的 GTID 头含一字节长度，QUERY 固定部分含库名共 37 字节。
            $sql = 'DROP TABLE t';
            $body = "\0" . str_repeat("\xaa", 16) . pack('PCPP', 3, 2, 0, 1) . str_repeat("\0", 7);
            $length = Event::HEADER_LENGTH + strlen($body) + 1 + 37 + strlen($sql);
            $head = $this->nextEvent(EventType::GTID, $body . chr($length));
            $last = $this->query($sql);
            $target = SeekTarget::located(new GtidBoundary(self::FILE, $start, $this->position,
                GtidIdentifier::fromGtid($head->data)));
            $events = (static function () use ($prefix, $change, $head, $last, $truncated, $db) {
                yield $prefix;
                self::assertSame(0, $db->query("SELECT COUNT(*) FROM sqlite_master WHERE name='cdc_schema_delta'")->fetchColumn());
                if ($change !== null) {
                    yield $change;
                    self::assertSame(1, $db->query('SELECT COUNT(*) FROM cdc_schema_delta')->fetchColumn());
                }
                yield $head;
                if (!$truncated) {
                    yield $last;
                }
            })();
            try {
                $tracker = $this->session->seek($base, $events, $stage, target: $target);
                self::assertFalse($truncated);
            } catch (CheckpointException $error) {
                if (!$truncated) {
                    throw $error;
                }
                self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
                self::assertEquals($base, $this->store->load());
                return;
            }
            $next = $stage->stagedCheckpoint($base, $tracker->freeze(self::FILE, $start));
            $stage->close();
            $this->store->publish($base, $next, $stage->path);
            $saved = $this->store->load();
            self::assertSame($start, $saved->position);
            self::assertSame($mixed ? ['id', 'amount'] : ['id'], array_column($saved->tables['t'], 'COLUMN_NAME'));
        } finally {
            unset($events, $db);
            $stage->close();
            $lock->release();
        }
    }

    /** S425。正式库和工作库分别计数，连续改列只更新一条定义。 */
    public function testThousandTablesOnlyWriteOneDefinition(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT PRIMARY KEY)')], $this->store);
        $one = $this->store->load();
        $names = array_map(static fn(int $i) => 't' . $i, range(1, 1000));
        $base = new Checkpoint('source', 'test', self::FILE, $this->position,
            array_fill_keys($names, $one->tables['t']),
            ['collation' => $one->schemaMetadata['collation'],
                'tables' => array_fill_keys($names, $one->schemaMetadata['tables']['t'])], 0);
        $this->store->initialize($base, true);
        $official = new PDO('sqlite:' . $this->store->path);
        $official->exec('CREATE TABLE touched (op TEXT, name TEXT)');
        foreach (['INSERT' => 'new', 'UPDATE' => 'new', 'DELETE' => 'old'] as $op => $row) {
            $official->exec("CREATE TRIGGER track_{$op} AFTER {$op} ON cdc_schema
                BEGIN INSERT INTO touched VALUES ('{$op}', {$row}.table_name); END");
        }
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $db = new PDO('sqlite:' . $stage->path);
            $events = (function () use ($db) {
                yield $this->query('CREATE VIEW v AS SELECT id FROM t1');
                yield $this->query('ALTER TABLE t9 ADD INDEX ix(id), LOCK=NONE');
                yield $this->query('DROP TABLE IF EXISTS v');
                self::assertSame(0, $db->query("SELECT COUNT(*) FROM sqlite_master
                    WHERE name IN ('cdc_schema', 'cdc_schema_delta')")->fetchColumn());
                yield $this->query('ALTER TABLE t9 RENAME COLUMN id TO n');
                yield $this->query('ALTER TABLE t9 ADD amount INT FIRST');
            })();
            $tracker = $this->session->seek($base, $events, $stage);
            self::assertSame(['t9'], $db->query('SELECT table_name FROM cdc_schema_delta')->fetchAll(PDO::FETCH_COLUMN));
            self::assertSame(0, $db->query("SELECT COUNT(*) FROM sqlite_master WHERE name='cdc_schema'")->fetchColumn());
            $next = $stage->stagedCheckpoint($base, $tracker->freeze(self::FILE, $this->position));
            self::assertSame(['amount', 'n'], array_column($next->tables['t9'], 'COLUMN_NAME'));
            self::assertSame('id', $base->tables['t9'][0]['COLUMN_NAME']);
            self::assertSame(['v' => true], $next->schemaMetadata['views']);
            $stage->close();
            $this->store->publish($base, $next, $stage->path);
            self::assertSame([['UPDATE', 't9']], $official->query('SELECT * FROM touched')->fetchAll(PDO::FETCH_NUM));
            self::assertEquals($next, $this->store->load());
        } finally {
            unset($db, $official);
            $stage->close();
            $lock->release();
        }
    }

    /** S426。逐组应用改名，只有工作库的同名记录可折叠。 */
    #[TestWith([[], ['a' => 'right_n', 'b' => 'left_n']])]
    #[TestWith([['DROP TABLE b', 'CREATE TABLE b(fresh INT PRIMARY KEY)'], ['a' => 'right_n', 'b' => 'fresh']])]
    #[TestWith([['DROP TABLE a,b'], []])]
    #[TestWith([['DROP DATABASE test'], [], true])]
    #[TestWith([['DROP DATABASE test', 'CREATE DATABASE test', 'CREATE TABLE a(id INT PRIMARY KEY)'], ['a' => 'id']])]
    public function testSeekFoldsRenamesAndDeletions(array $tail, array $columns, bool $dropped = false): void
    {
        $this->session->subscribe($this->initial, [
            $this->query('CREATE TABLE a(left_n INT PRIMARY KEY)'),
            $this->query('CREATE TABLE b(right_n INT PRIMARY KEY)'),
            $this->query('CREATE VIEW v AS SELECT 1'),
        ], $this->store);
        $base = $this->store->load();
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $events = [$this->query('RENAME TABLE a TO tmp, b TO a, tmp TO b'), ...array_map($this->query(...), $tail)];
            $tracker = $this->session->seek($base, $events, $stage);
            $next = $stage->stagedCheckpoint($base, $tracker->freeze(self::FILE, $this->position));
            self::assertSame(array_keys($columns), array_keys($next->tables));
            self::assertSame($dropped, $next->schemaMetadata['dropped'] ?? false);
            self::assertSame(in_array('DROP DATABASE test', $tail, true) ? [] : ['v' => true],
                $next->schemaMetadata['views'] ?? []);
            foreach ($columns as $name => $column) {
                self::assertSame($column, $next->tables[$name][0]['COLUMN_NAME']);
                self::assertSame($column, $next->schemaMetadata['tables'][$name]['primaryKey'][0]['column']);
            }
            $stage->close();
            $this->store->publish($base, $next, $stage->path);
            $saved = $this->store->load();
            self::assertSame($next->tables, $saved->tables);
            self::assertSame($next->schemaMetadata, $saved->schemaMetadata);
            self::assertEquals($next, $saved);
        } finally {
            $stage->close();
            $lock->release();
        }
    }

    /** S365。没有表变化记录的库级 DDL 仍须发布结构头。 */
    #[TestWith(['ALTER DATABASE test COLLATE utf8mb4_bin', ['collation' => 'utf8mb4_bin']])]
    #[TestWith(['DROP DATABASE test', ['dropped' => true]])]
    public function testPublishEmptyDatabaseMetadata(string $sql, array $metadata): void
    {
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $tracker = $this->session->seek($this->initial, [$this->query($sql)], $stage);
            $next = $stage->stagedCheckpoint($this->initial, $tracker->freeze(self::FILE, $this->position));
            $stage->close();
            $this->store->publish($this->initial, $next, $stage->path);
            $saved = $this->store->load();
            self::assertSame($this->position, $saved->position);
            self::assertSame([], $saved->tables);
            self::assertSame($metadata + ['tables' => []], $saved->schemaMetadata);
        } finally {
            $stage->close();
            $lock->release();
        }
    }

    /** S214。首次 DDL 失败时建表也回滚，删空和未改动两种结果不可混淆。 */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testRecordDeltaOnlyOnFirstTableChange(bool $drop): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $base = $this->store->load();
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $seek = new SubscriptionSession();
            $db = new PDO('sqlite:' . $stage->path);
            $prepared = $seek->seek($base, $this->prepare('a', 1), $stage);
            $start = $stage->stagedCheckpoint($base, $prepared->freeze(self::FILE, $this->position));
            self::assertSame($base->tables, $start->tables);
            $db->exec("CREATE TRIGGER abort_first BEFORE UPDATE ON cdc_checkpoint
                BEGIN SELECT RAISE(ABORT,'拒绝首次结构写入'); END");
            $events = [$this->query('ALTER TABLE t RENAME COLUMN id TO n'), $this->query('ALTER TABLE t ADD amount INT')];
            if ($drop) {
                $events[] = $this->query('DROP TABLE t');
            }
            try {
                $seek->seek($start, $events, $stage);
                self::fail('必须回滚首次结构写入');
            } catch (CheckpointException $e) {
                self::assertSame(CheckpointError::STORAGE_ERROR, $e->reason);
            }
            self::assertSame(0, $db->query("SELECT COUNT(*) FROM sqlite_master WHERE name='cdc_schema_delta'")->fetchColumn());
            self::assertEquals($base, $this->store->load());
            self::assertSame([], $this->store->pendingXa());
            $db->exec('DROP TRIGGER abort_first');
            $tracker = $seek->seek($start, $events, $stage);
            $next = $stage->stagedCheckpoint($base, $tracker->freeze(self::FILE, $this->position));
            $stage->close();
            $this->store->publish($base, $next, $stage->path);
            self::assertEquals($next, $this->store->load());
            self::assertSame($drop ? [] : ['n', 'amount'], array_column($next->tables['t'] ?? [], 'COLUMN_NAME'));
            self::assertCount(1, $this->store->pendingXa());
        } finally {
            unset($db);
            $stage->close();
            $lock->release();
        }
    }

    public function testWorkFileSkipsOrdinaryProgressButKeepsLastTimestamp(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $base = $this->store->load();
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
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
            $progress = $session->seek($base, $rows, $stage);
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
            $tracker = $session->seek($base, $events, $stage);
            self::assertSame(456, $tracker->timestamp());
            self::assertSame([$ddl->nextPosition, $prepared, $end->nextPosition],
                $db->query('SELECT pos FROM updates ORDER BY rowid')->fetchAll(PDO::FETCH_COLUMN));
            self::assertArrayHasKey('u', $stage->stagedCheckpoint($base, $tracker->freeze(self::FILE, $this->position))->tables);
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
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (amount INT)')], $this->store);
        $fresh = $this->store->load();
        (new SubscriptionSession())->subscribe($fresh, [
            $this->query('ALTER TABLE t RENAME COLUMN amount TO price'), ...$this->prepare('a', 11),
        ], $this->store);
        $old = $this->store->load();
        $pending = $this->store->pendingXa();
        $updated = $this->store->refreshSchema($old, $fresh)->checkpoint;
        $this->store->close();
        self::assertEquals($updated, $this->store->load());
        self::assertSame($old->position, $updated->position);
        self::assertSame($old->lastGtid, $updated->lastGtid);
        self::assertSame($pending, $this->store->pendingXa());
        $rows = [];
        (new SubscriptionSession())->subscribe($updated, [
            $this->query("XA COMMIT X'61',X'',1"), $this->query('BEGIN'),
            ...$this->insert('t', 22), $this->query('COMMIT'),
        ], $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$rows): void {
                $row = $tx->getEvents()[0];
                $rows[] = [$row->getAfter(), $row->toSql()->toPlainText()];
            }));
        self::assertSame([
            [['price' => 11], 'INSERT INTO `test`.`t` (`price`) VALUES (11)'],
            [['amount' => 22], 'INSERT INTO `test`.`t` (`amount`) VALUES (22)'],
        ], $rows);
        self::assertSame([], $this->store->pendingXa());
    }

    public function testSubscribeDeliversRowsAndDdlBeforeXaDecision(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (old_id INT)')], $this->store);
        $events = [$this->query('BEGIN'), ...$this->insert('t', 1), $this->query('COMMIT'),
            $this->query('ALTER TABLE t RENAME COLUMN old_id TO id'), ...$this->prepare('a', 2)];
        $seen = [];
        $accept = static function (Transaction $tx) use (&$seen): void {
            $seen[] = $tx->isDdl() ? 'DDL' : $tx->getEvents()[0]->getAfter();
        };
        $this->session->subscribe($this->store->load(), $events, $this->store, new SubscriptionOptions($accept));
        self::assertSame([['old_id' => 1], 'DDL'], $seen);
        $this->store->close();
        (new SubscriptionSession())->subscribe($this->store->load(), [$this->query("XA COMMIT X'61',X'',1")],
            $this->store, new SubscriptionOptions($accept));
        self::assertSame([['old_id' => 1], 'DDL', ['id' => 2]], $seen);
    }

    /** S222、S223。工作库先结束继承分支，再用同名 XID 保存新结构下的行。 */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testSeekReusesXidAfterRename(bool $finish): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (old_id INT)'),
            ...$this->prepare('a', 1)], $this->store);
        $base = $this->store->load();
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $events = [$this->query("XA ROLLBACK X'61',X'',1"),
                $this->query('BEGIN'), ...$this->insert('t', 1), $this->query('COMMIT'),
                $this->query('ALTER TABLE t RENAME COLUMN old_id TO id'), ...$this->prepare('a', 2)];
            if ($finish) {
                $events[] = $this->query("XA COMMIT X'61',X'',1");
            }
            $session = new SubscriptionSession();
            $tracker = $session->seek($base, $events, $stage);
            $next = $stage->stagedCheckpoint($base, $tracker->freeze(self::FILE, $this->position));
            $stage->close();
            $this->store->publish($base, $next, $stage->path);
            self::assertCount($finish ? 0 : 1, $this->store->pendingXa());
            if (!$finish) {
                $rows = [];
                $this->session->subscribe($this->store->load(), [$this->query("XA COMMIT X'61',X'',1")],
                    $this->store,
                    new SubscriptionOptions(static function (Transaction $tx) use (&$rows): void {
                        $rows[] = $tx->getEvents()[0]->getAfter();
                    }));
                self::assertSame([['id' => 2]], $rows);
                self::assertSame([], $this->store->pendingXa());
            }
        } finally {
            $stage->close();
            $lock->release();
        }
    }

    public function testPublishRollsBackAllChangesAndNeverCopiesUnchangedXa(): void
    {
        $base = $this->initial;
        (new SubscriptionSession())->subscribe($base, [$this->query('CREATE TABLE t (id INT)'),
            ...$this->prepare('a', 1), ...$this->prepare('b', 2)], $this->store);
        $base = $this->store->load();
        $pending = $this->store->pendingXa();
        $lock = new SubscriptionLock($this->store->path);
        $work = $lock->createWorkFile();
        $stage = new CheckpointStore($work);
        try {
            $stage->stage($this->store->path);
            self::assertSame([], $stage->pendingXa());
            $tracker = (new SubscriptionSession())->seek($base, [
                $this->query("XA COMMIT X'61',X'',1"), ...$this->prepare('a', 3),
                $this->query("XA ROLLBACK X'61',X'',1"), ...$this->prepare('a', 4),
                ...$this->prepare('c', 5), $this->query("XA COMMIT X'63',X'',1"),
                $this->query('CREATE TABLE u (n INT)'),
            ], $stage);
            $next = $stage->stagedCheckpoint($base, $tracker->freeze(self::FILE, $this->position));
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
            (new SubscriptionSession())->subscribe($this->store->load(), [
                $this->query("XA COMMIT X'61',X'',1"), $this->query("XA COMMIT X'62',X'',1"),
            ], $this->store,
                new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                    $seen[] = $tx->getEvents()[0]->getAfter()['id'];
                }));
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
        $stage->stage($path);
        $tracker = (new SubscriptionSession())->seek($this->initial, [$this->query('CREATE TABLE t (id INT)')], $stage);
        $published = $stage->stagedCheckpoint($this->initial, $tracker->freeze(self::FILE, $this->position));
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
