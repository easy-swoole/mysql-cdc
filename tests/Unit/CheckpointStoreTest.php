<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Tests\Support\OrdersSchema;
use InvalidArgumentException;
use PDO;
use PDOException;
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
        unlink($this->path);
    }

    public function testRejectsPositionBeforeBinlogHeader(): void
    {
        $this->expectException(InvalidArgumentException::class);
        new Checkpoint('u', 'db', 'log', 3, []);
    }

    public function testDuplicateInitializationPreservesFirstSnapshot(): void
    {
        $store = new CheckpointStore($this->path);
        $snapshot = new Checkpoint('u', 'db', 'binlog.000001', 4, ['表' => [['COLUMN_NAME' => '名称']]]);
        $store->initialize($snapshot);

        $this->expectException(PDOException::class);
        try {
            $store->initialize(new Checkpoint('u', 'db', 'binlog.000002', 8, []));
        } finally {
            self::assertEquals($snapshot, (new CheckpointStore($this->path))->load());
        }
    }

    private function saveOrders(): array
    {
        $schema = OrdersSchema::create();
        $schema->apply('shop', OrdersSchema::ALTER);
        $snapshot = $schema->snapshot('shop');
        (new CheckpointStore($this->path))->initialize(new Checkpoint(
            'source', 'shop', 'binlog.000031', 550, $snapshot['tables'], $snapshot['metadata']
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

    public function testLegacyCheckpointCannotInferMissingMetadata(): void
    {
        $tables = $this->saveOrders()['tables'];
        // 旧版 schema_json 只有列定义，没有索引和表默认排序规则。
        $db = new PDO('sqlite:' . $this->path);
        $db->prepare('UPDATE cdc_checkpoint SET schema_json = ?')->execute([json_encode($tables, JSON_THROW_ON_ERROR)]);
        $legacy = SchemaRepository::fromCheckpoint((new CheckpointStore($this->path))->load());
        self::assertSame($tables['orders'], $legacy->getTable('shop', 'orders')->getColumns());

        $this->expectException(SchemaException::class);
        try {
            $legacy->apply('shop', 'ALTER TABLE orders ADD remark TEXT');
        } finally {
            self::assertSame($tables['orders'], $legacy->getTable('shop', 'orders')->getColumns());
        }
    }
}
