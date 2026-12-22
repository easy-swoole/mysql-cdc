<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Tests\Support\OrdersSchema;
use EasySwoole\MysqlCdc\Transaction;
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

    public function testRejectsPositionBeforeBinlogHeader(): void
    {
        $this->expectException(InvalidArgumentException::class);
        new Checkpoint('u', 'db', 'log', 3, [], [], 0);
    }

    public function testDuplicateInitializationPreservesFirstSnapshot(): void
    {
        $store = new CheckpointStore($this->path);
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE 表 (名称 TEXT)');
        $snapshot = $schema->snapshot('db');
        $first = new Checkpoint('u', 'db', 'binlog.000001', 4, $snapshot['tables'], $snapshot['metadata'], 1, historyDigest: hash('sha256', 'initial'));
        $store->initialize($first);

        $this->expectException(CheckpointException::class);
        try {
            $store->initialize(new Checkpoint('u', 'db', 'binlog.000002', 8, $snapshot['tables'], $snapshot['metadata'], 1, historyDigest: hash('sha256', 'initial')));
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

    private function saveOrders(): array
    {
        $schema = OrdersSchema::create();
        $schema->apply('shop', OrdersSchema::ALTER);
        $snapshot = $schema->snapshot('shop');
        (new CheckpointStore($this->path))->initialize(new Checkpoint(
            'source', 'shop', 'binlog.000031', 550, $snapshot['tables'], $snapshot['metadata'], 0, historyDigest: hash('sha256', 'initial'),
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

    public function testInvalidHistoryDigestStopsLocalReadAndResume(): void
    {
        $this->saveOrders();
        $db = new PDO('sqlite:' . $this->path);
        $cdc = new MysqlCdc(new Config(['sqlitePath' => $this->path, 'database' => 'shop', 'serverId' => 12]));
        foreach ([null, '', 'abc', str_repeat('g', 64), str_repeat('A', 64), str_repeat('f', 64) . "\n"] as $digest) {
            $db->prepare('UPDATE cdc_checkpoint SET history_digest = ?')->execute([$digest]);
            foreach ([fn() => $cdc->getCheckpoint(), fn() => $cdc->subscribe(
                static fn() => self::fail('摘要损坏不能交付'), StartupMode::RESUME
            )] as $read) {
                try {
                    $read();
                    self::fail('摘要损坏不能继续');
                } catch (CheckpointException $error) {
                    self::assertSame(CheckpointError::INVALID_SCHEMA, $error->reason);
                }
            }
            self::assertSame($digest, $db->query('SELECT history_digest FROM cdc_checkpoint')->fetchColumn());
        }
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

    public function testResetWriteFailurePreservesEntireCheckpoint(): void
    {
        $snapshot = $this->saveOrders();
        $store = new CheckpointStore($this->path);
        $prepare = new Transaction(null, null, 1, 'source', 'binlog.000031', 550, 600, 123, [], [],
            XaPhase::PREPARE, "X'61',X'',1");
        $store->advance($prepare, 'binlog.000031', 550, 0, hash('sha256', 'prepare'));
        $before = $store->load();
        $pending = $store->pendingXa();
        self::assertCount(1, $pending);
        $db = new PDO('sqlite:' . $this->path);
        self::assertSame('wal', $db->query('PRAGMA journal_mode')->fetchColumn());
        $replacement = new Checkpoint(
            'new', 'shop', 'binlog.000099', 700, $snapshot['tables'], $snapshot['metadata'], 1, 123, 456, 444, hash('sha256', 'replacement'),
        );
        // 已重建三张表并写入新位点后，在写入列定义时触发 JSON 编码失败。
        $columns = $snapshot['tables'];
        $columns['orders'][0]['GENERATION_EXPRESSION'] = "\xff";
        try {
            $store->initialize(new Checkpoint('new', 'shop', 'binlog.000099', 700, $columns,
                $snapshot['metadata'], 1, historyDigest: $replacement->historyDigest), true);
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
        $db->exec("UPDATE cdc_checkpoint SET schema_json = '{\"version\":5}'");
        $db->exec('ALTER TABLE cdc_checkpoint RENAME COLUMN history_digest TO legacy_digest');
        $cdc = new MysqlCdc(new Config(['sqlitePath' => $this->path, 'database' => 'shop']));
        foreach (StartupMode::cases() as $mode) {
            try {
                $cdc->initialize($mode);
                self::fail('不兼容的版本不能续读');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::INVALID_SCHEMA, $error->reason);
            }
            self::assertSame($replacement->historyDigest, $db->query('SELECT legacy_digest FROM cdc_checkpoint')->fetchColumn());
        }
        $store->initialize($replacement, true);
        self::assertEquals($replacement, $cdc->getCheckpoint());
        self::assertNotContains('legacy_digest', $db->query('PRAGMA table_info(cdc_checkpoint)')->fetchAll(PDO::FETCH_COLUMN, 1));
    }

    public function testInvalidSnapshotCannotBePublishedOrRestored(): void
    {
        $snapshot = $this->saveOrders();
        $store = new CheckpointStore($this->path);
        $before = $store->load();
        unset($snapshot['metadata']['tables']['orders']['indexes']);
        try {
            $store->initialize(new Checkpoint(
                'source', 'shop', 'log', 4, $snapshot['tables'], $snapshot['metadata'], 0, historyDigest: hash('sha256', 'initial'),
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
