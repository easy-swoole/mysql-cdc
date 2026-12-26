<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\CheckpointProgress;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Runtime\Bootstrap;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\XaStore;
use EasySwoole\MysqlCdc\Tests\Support\FileProgress;
use EasySwoole\MysqlCdc\Tests\Support\OrdersSchema;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionMetadata;
use InvalidArgumentException;
use PDO;
use PDOException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class CheckpointStoreTest extends TestCase
{
    private string $path;

    protected function setUp(): void
    {
        $this->path = tempnam(sys_get_temp_dir(), 'mysql-cdc-');
    }

    protected function tearDown(): void
    {
        foreach (['', '-shm', '-wal', '.lock'] as $suffix) {
            if (is_file($this->path . $suffix)) {
                unlink($this->path . $suffix);
            }
        }
    }

    #[TestWith([3])]
    #[TestWith([0x100000000])]
    public function testRejectsPositionOutsideFileRange(int $position): void
    {
        $this->expectException(InvalidArgumentException::class);
        new Checkpoint('u', 'db', 'log', $position, [], [], 0);
    }

    public function testResumeKeepsPrimaryKeyWithoutSecondaryIndexes(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('shop', 'CREATE TABLE p (id INT PRIMARY KEY)');
        $schema->apply('shop', 'CREATE TABLE t (a INT, b INT PRIMARY KEY, CONSTRAINT k FOREIGN KEY(a) REFERENCES p(id))');
        $snapshot = $schema->snapshot('shop');
        $store = new CheckpointStore($this->path);
        $store->initialize(new Checkpoint(
            'source', 'shop', 'binlog.000031', 550, $snapshot['tables'], $snapshot['metadata'], 0,
        ));
        $store->close();

        $config = new Config(['user' => 'reader', 'database' => 'shop', 'sqlitePath' => $this->path]);
        $saved = Bootstrap::load($config, new CheckpointStore($this->path), StartupMode::RESUME);
        $restored = SchemaRepository::fromCheckpoint($saved->checkpoint);
        self::assertSame(['b'], $restored->getTable('shop', 't')->getPrimaryKey());
        self::assertSame(['collation','primaryKey'], array_keys($saved->checkpoint->schemaMetadata['tables']['t']));
        $restored->apply('shop', 'ALTER TABLE t ADD KEY ab(a,b)');
        self::assertSame($snapshot, $restored->snapshot('shop'));
    }

    public function testDuplicateInitializationPreservesFirstSnapshot(): void
    {
        $store = new CheckpointStore($this->path);
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE 表 (名称 TEXT)');
        $snapshot = $schema->snapshot('db');
        $first = new Checkpoint('u', 'db', 'binlog.000001', 4, $snapshot['tables'], $snapshot['metadata'], 1);
        $store->initialize($first);

        $this->expectException(CheckpointException::class);
        try {
            $store->initialize(new Checkpoint('u', 'db', 'binlog.000002', 8, $snapshot['tables'], $snapshot['metadata'], 1));
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
            self::assertInstanceOf(PDOException::class, $error->getPrevious());
            throw $error;
        } finally {
            $restored = (new CheckpointStore($this->path))->load();
            self::assertEquals($first, $restored);
            self::assertSame($snapshot, SchemaRepository::fromCheckpoint($restored)->snapshot('DB'));
        }
    }

    public function testPositionReadsOnlyCommittedSourceAndOffset(): void
    {
        $reader = new MysqlCdc(new Config(['sqlitePath' => $this->path]));
        unlink($this->path);
        self::assertNull($reader->getCheckpointPosition());
        self::assertFileDoesNotExist($this->path);
        $store = new CheckpointStore($this->path);
        $this->saveOrders();
        $db = new PDO('sqlite:' . $this->path);
        $db->exec("UPDATE cdc_checkpoint SET server_uuid='A', binlog_file='f1', binlog_position=500");
        $db->beginTransaction();
        $db->exec("UPDATE cdc_checkpoint SET binlog_position=800");
        self::assertEquals(new BinlogPosition('f1', 500, 'A'), $reader->getCheckpointPosition());
        $db->commit();
        self::assertEquals(new BinlogPosition('f1', 800, 'A'), $reader->getCheckpointPosition());
        $db->exec("UPDATE cdc_checkpoint SET server_uuid='B', binlog_file='f2', binlog_position=120, schema_json='{'");
        self::assertEquals(new BinlogPosition('f2', 120, 'B'), $reader->getCheckpointPosition());
        try {
            $reader->getCheckpoint();
            self::fail('完整读取仍需验证表结构');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::INVALID_SCHEMA, $error->reason);
        }
        $db->exec('DELETE FROM cdc_checkpoint');
        self::assertNull($reader->getCheckpointPosition());
        $store->clear();
        self::assertNull($reader->getCheckpointPosition());
    }

    public function testPositionCannotReturnAnUnrepresentableOffset(): void
    {
        $this->saveOrders();
        $db = new PDO('sqlite:' . $this->path);
        $db->exec('UPDATE cdc_checkpoint SET binlog_position=4294967296');
        try {
            (new CheckpointStore($this->path))->loadPosition();
            self::fail('轻量读取不能返回越界位置');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::INVALID_POSITION, $error->reason);
        }
    }

    public function testPositionStorageErrorIsNotAnEmptyCheckpoint(): void
    {
        file_put_contents($this->path, 'invalid sqlite file');
        try {
            (new CheckpointStore($this->path))->loadPosition();
            self::fail('损坏的文件应报告存储错误');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
        }
    }

    private function saveOrders(): array
    {
        $schema = OrdersSchema::create();
        $schema->apply('shop', OrdersSchema::ALTER);
        $snapshot = $schema->snapshot('shop');
        (new CheckpointStore($this->path))->initialize(new Checkpoint(
            'source', 'shop', 'binlog.000031', 550, $snapshot['tables'], $snapshot['metadata'], 0,
        ));
        return $snapshot;
    }

    public function testInvalidLastGtidIsRejected(): void
    {
        $this->saveOrders();
        $db = new PDO('sqlite:' . $this->path);
        $db->exec("UPDATE cdc_checkpoint SET last_gtid = 'bad:1'");
        try {
            (new CheckpointStore($this->path))->load();
            self::fail();
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::INVALID_SCHEMA, $error->reason);
        }
    }

    public function testCheckpointStoresNextPositionWithoutHistoryDigest(): void
    {
        $this->saveOrders();
        $db = new PDO('sqlite:' . $this->path);
        $columns = $db->query('PRAGMA table_info(cdc_checkpoint)')->fetchAll(PDO::FETCH_COLUMN, 1);
        self::assertNotContains('history_digest', $columns);
        $store = new CheckpointStore($this->path);
        $store->advance(new BinlogPosition('binlog.000031', 550, 'source'),
            new CheckpointProgress(new BinlogPosition('binlog.000031', 943718400, 'source'), 123));
        $store->close();
        $checkpoint = $store->load();
        self::assertSame(943718400, $checkpoint->position);
        self::assertSame(123, $checkpoint->eventTimestamp);
        self::assertFalse(property_exists($checkpoint, 'historyDigest'));
    }

    public function testRestoredSchemaRetainsKeysAndCharset(): void
    {
        $snapshot = $this->saveOrders();
        $restored = SchemaRepository::fromCheckpoint((new CheckpointStore($this->path))->load());
        self::assertSame($snapshot, $restored->snapshot('shop'));

        $restored->apply('shop', 'ALTER TABLE orders ADD address VARCHAR(32), CHANGE id pk BIGINT UNSIGNED');
        $table = $restored->getTable('shop', 'orders');
        self::assertSame(['tenant', 'pk'], $table->getPrimaryKey());
        self::assertSame('latin1', $table->getColumn('address')['CHARACTER_SET_NAME']);
    }

    #[TestWith(['version'])]
    #[TestWith(['lowerCaseTableNames'])]
    #[TestWith(['tables'])]
    #[TestWith(['metadata'])]
    public function testIncompleteCheckpointIsRejected(string $field): void
    {
        $this->saveOrders();
        $db = new PDO('sqlite:' . $this->path);
        $json = $db->query('SELECT schema_json FROM cdc_checkpoint')->fetchColumn();
        $schema = json_decode($json, true, 512, JSON_THROW_ON_ERROR);
        unset($schema[$field]);
        $db->prepare('UPDATE cdc_checkpoint SET schema_json = ?')->execute([json_encode($schema, JSON_THROW_ON_ERROR)]);

        $this->expectException(CheckpointException::class);
        $this->expectExceptionMessage('断点结构不完整或格式不支持');
        (new CheckpointStore($this->path))->load();
    }

    public function testLocalOperationsAndResumeDoNotCreateMissingSnapshot(): void
    {
        unlink($this->path);
        $cdc = new MysqlCdc(new Config(['sqlitePath' => $this->path, 'database' => 'shop']));
        self::assertNull($cdc->getCheckpoint());
        self::assertSame([], $cdc->getPendingXaTransactions());
        self::assertFileDoesNotExist($this->path);
        self::assertFileDoesNotExist($this->path . '.lock');
        try {
            $cdc->initialize(StartupMode::RESUME);
            self::fail('无断点时不应恢复成功');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::NOT_FOUND, $error->reason);
        }
        $cdc->clear();
        self::assertFileDoesNotExist($this->path);

        $this->saveOrders();
        self::assertSame(550, $cdc->getCheckpoint()->position);
        $cdc->clear();
        self::assertNull($cdc->getCheckpoint());
        self::assertSame([], $cdc->getPendingXaTransactions());
        self::assertFileExists($this->path);
        try {
            $cdc->initialize(StartupMode::RESUME);
            self::fail('清空后不能直接续读');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::NOT_FOUND, $error->reason);
        }
    }

    public function testPendingXaReadSnapshotSurvivesConcurrentClear(): void
    {
        $this->saveOrders();
        $reader = new CheckpointStore($this->path);
        $writer = new CheckpointStore($this->path);
        $this->prepareBranch($writer);
        $expected = $reader->pendingXa();
        self::assertCount(1, $expected);

        // 在存在性检查和读取摘要之间精确插入另一个连接的清空操作。
        $snapshot = (new \ReflectionMethod($reader, 'openReadSnapshot'))->invoke($reader, 'cdc_xa_transaction');
        $writer->clear();
        self::assertSame($expected, XaStore::pending($snapshot));
        $snapshot->commit();
        self::assertSame([], $reader->pendingXa());
    }

    private function prepareBranch(CheckpointStore $store): void
    {
        $prepare = new Transaction(new TransactionMetadata(null, null, 1, 'source', 'binlog.000031', 550, 600, 123), [], [],
            XaPhase::PREPARE, "X'61',X'',1");
        $store->advance(new BinlogPosition('binlog.000031', 550, $prepare->getServerUuid()),
            FileProgress::fromTransaction($prepare), $prepare);
    }

    public function testResetWriteFailurePreservesEntireCheckpoint(): void
    {
        $snapshot = $this->saveOrders();
        $store = new CheckpointStore($this->path);
        $this->prepareBranch($store);
        $before = $store->load();
        $pending = $store->pendingXa();
        self::assertCount(1, $pending);
        $db = new PDO('sqlite:' . $this->path);
        self::assertSame('wal', $db->query('PRAGMA journal_mode')->fetchColumn());
        $replacement = new Checkpoint(
            'new', 'shop', 'binlog.000099', 700, $snapshot['tables'], $snapshot['metadata'], 1, 123, 456, 444,
        );
        // 已重建三张表并写入新位点后，在写入列定义时触发 JSON 编码失败。
        $columns = $snapshot['tables'];
        $columns['orders'][0]['GENERATION_EXPRESSION'] = "\xff";
        try {
            $store->initialize(new Checkpoint('new', 'shop', 'binlog.000099', 700, $columns,
                $snapshot['metadata'], 1), true);
            self::fail('重置不应成功');
        } catch (CheckpointException $error) {
            self::assertInstanceOf(\JsonException::class, $error->getPrevious());
        }
        $store->close();
        self::assertEquals($before, $store->load());
        self::assertSame($pending, $store->pendingXa());
        $store->initialize($replacement, true);
        self::assertEquals($replacement, $store->load());
        self::assertSame([], $store->pendingXa());
    }

    public function testIncompatibleVersionIsOnlyRebuiltOnReset(): void
    {
        $this->saveOrders();
        $store = new CheckpointStore($this->path);
        $replacement = $store->load();
        $db = new PDO('sqlite:' . $this->path);
        $schema = json_decode($db->query('SELECT schema_json FROM cdc_checkpoint')->fetchColumn(), true);
        self::assertSame(11, $schema['version']);
        $schema['version'] = 10;
        $db->prepare('UPDATE cdc_checkpoint SET schema_json = ?')->execute([json_encode($schema, JSON_THROW_ON_ERROR)]);
        $db->exec("ALTER TABLE cdc_checkpoint ADD COLUMN history_digest TEXT DEFAULT 'legacy'");
        $cdc = new MysqlCdc(new Config(['sqlitePath' => $this->path, 'database' => 'shop']));
        foreach (StartupMode::cases() as $mode) {
            try {
                $cdc->initialize($mode);
                self::fail('不兼容的版本不能续读');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::INVALID_SCHEMA, $error->reason);
            }
            self::assertSame('legacy', $db->query('SELECT history_digest FROM cdc_checkpoint')->fetchColumn());
        }
        $store->initialize($replacement, true);
        self::assertEquals($replacement, $cdc->getCheckpoint());
        self::assertNotContains('history_digest', $db->query('PRAGMA table_info(cdc_checkpoint)')->fetchAll(PDO::FETCH_COLUMN, 1));
    }

    public function testInvalidSnapshotCannotBePublishedOrRestored(): void
    {
        $snapshot = $this->saveOrders();
        $store = new CheckpointStore($this->path);
        $before = $store->load();
        unset($snapshot['metadata']['tables']['orders']['primaryKey']);
        try {
            $store->initialize(new Checkpoint(
                'source', 'shop', 'log', 4, $snapshot['tables'], $snapshot['metadata'], 0,
            ), true);
            self::fail('不完整的表结构不应覆盖原断点');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::INVALID_SCHEMA, $error->reason);
        }
        self::assertEquals($before, $store->load());
        $db = new PDO('sqlite:' . $this->path);
        $db->exec("UPDATE cdc_checkpoint SET schema_json = 'invalid'");
        $cdc = new MysqlCdc(new Config(['sqlitePath' => $this->path, 'database' => 'shop']));
        foreach ([StartupMode::AUTO, StartupMode::RESUME] as $mode) {
            try {
                $cdc->initialize($mode);
                self::fail('不应静默创建新的订阅');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::INVALID_SCHEMA, $error->reason);
            }
        }
        $cdc->clear();
        self::assertNull($cdc->getCheckpoint());
    }

    public function testDamagedDatabaseIsNotAnEmptySubscription(): void
    {
        file_put_contents($this->path, 'damaged SQLite file');
        $cdc = new MysqlCdc(new Config(['sqlitePath' => $this->path, 'database' => 'shop']));
        try {
            $cdc->initialize();
            self::fail('损坏的数据库不应被覆盖');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
        }
        self::assertSame('damaged SQLite file', file_get_contents($this->path));
    }
}
