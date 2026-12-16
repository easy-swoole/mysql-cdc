<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Tests\Support\OrdersSchema;
use InvalidArgumentException;
use PDO;
use PDOException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class CheckpointStoreTest extends TestCase
{
    private string $path;

    protected function setUp(): void
    {
        $this->path = tempnam(sys_get_temp_dir(), 'mysql-cdc-');
    }

    protected function tearDown(): void
    {
        unlink($this->path);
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
        $first = new Checkpoint('u', 'db', 'binlog.000001', 4, $snapshot['tables'], $snapshot['metadata'], 1);
        $store->initialize($first);

        $this->expectException(PDOException::class);
        try {
            $store->initialize(new Checkpoint('u', 'db', 'binlog.000002', 8, $snapshot['tables'], $snapshot['metadata'], 1));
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
            'source', 'shop', 'binlog.000031', 550, $snapshot['tables'], $snapshot['metadata'], 0,
        ));
        return $snapshot;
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

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('断点结构不完整或格式不支持');
        (new CheckpointStore($this->path))->load();
    }
}
