<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\Mysqli\Protocol\Connection;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;

final class ReplicationTest extends MySqlTestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(19001);
        $this->config->setTimeout(3.0);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'mysql-cdc-'));
    }

    protected function tearDown(): void
    {
        $this->removeCheckpoint();
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testRestartAndReplicationStream(bool $compress): void
    {
        $this->config->setCompress($compress);
        $this->runInCoroutine(function () use ($compress): void {
            $sql = new Connection($this->config);
            $table = 'cdc_' . bin2hex(random_bytes(6));
            $sql->connect();
            try {
                self::assertSame($compress, $sql->isCompressionEnabled());
                $sql->query("CREATE TABLE {$table} (id INT PRIMARY KEY, old_name VARCHAR(32),
                    KEY ix (old_name(8), id)) DEFAULT CHARSET=latin1");
                try {
                    $this->verifyRestart($sql, $table);
                } finally {
                    $sql->query("DROP TABLE {$table}");
                }
            } finally {
                $sql->close();
            }
        });
    }

    private function verifyRestart(Connection $sql, string $table): void
    {
        $initial = (new MysqlCdc($this->config))->initialize();
        self::assertSame(['id', 'old_name'], array_column($initial->tables[$table], 'COLUMN_NAME'));

        // 停机期间发生两次 DDL，最后的表与最初列数和类型都相同。
        $sql->query("INSERT INTO {$table} VALUES (1, 'a')");
        $add = "ALTER TABLE {$table} ADD COLUMN new_name VARCHAR(32) AFTER id";
        $drop = "ALTER TABLE {$table} DROP COLUMN old_name";
        $sql->query($add);
        $sql->query("UPDATE {$table} SET new_name = 'b' WHERE id = 1");
        $sql->query($drop);
        $sql->query("INSERT INTO {$table} VALUES (2, 'c')");

        $cdc = new MysqlCdc($this->config);
        $checkpoint = $cdc->initialize(StartupMode::RESUME);
        self::assertEquals($initial, $checkpoint, '重启时使用了新结构或新位点');
        $schema = SchemaRepository::fromCheckpoint($checkpoint);
        $old = $schema->getTable('cdc_test', $table);
        self::assertSame(['id'], $old->getPrimaryKey());
        self::assertSame([8], $old->getIndexes()['ix']['prefixes']);
        $schema->apply('cdc_test', $add);
        $middle = $schema->getTable('cdc_test', $table);
        self::assertSame(['id', 'new_name', 'old_name'], $middle->getColumnNames());
        self::assertSame('latin1', $middle->getColumn('new_name')['CHARACTER_SET_NAME']);
        $schema->apply('cdc_test', $drop);
        $current = $schema->getTable('cdc_test', $table);
        self::assertSame(['id', 'new_name'], $current->getColumnNames());
        self::assertSame(['id'], $current->getIndexes()['ix']['columns']);
        self::assertSame(['id', 'old_name'], $old->getColumnNames());

        $this->verifyStream($sql, $cdc, $table);
        self::assertEquals($initial, $cdc->initialize(), '未确认的读取推进了断点');
        $reset = $cdc->initialize(StartupMode::RESET);
        self::assertSame(['id', 'new_name'], array_column($reset->tables[$table], 'COLUMN_NAME'));
        self::assertNotSame([$initial->file, $initial->position], [$reset->file, $reset->position]);
        self::assertEquals($reset, $cdc->initialize(StartupMode::RESUME));
    }

    private function verifyStream(Connection $sql, MysqlCdc $cdc, string $table): void
    {
        $types = [];
        $expected = [EventType::WRITE_ROWS, EventType::QUERY, EventType::UPDATE_ROWS, EventType::QUERY, EventType::WRITE_ROWS];
        $sentDelete = false;
        $deadline = microtime(true) + 10;
        $map = null;
        $widths = [];
        foreach ($cdc->events() as $event) {
            if (microtime(true) >= $deadline) {
                self::fail('事件读取超时');
            }
            if ($event->type === EventType::TABLE_MAP) {
                $map = $event->data;
                self::assertSame('cdc_test', $map->database);
                self::assertSame($table, $map->table);
                $widths[] = $map->columnCount;
            }
            if ($event->type === EventType::QUERY && str_contains($event->data->sql, "ALTER TABLE {$table}")) {
                self::assertSame('cdc_test', $event->data->database);
                self::assertNotNull($event->data->sqlMode);
                $types[] = EventType::QUERY;
            } elseif (in_array($event->type, [EventType::WRITE_ROWS, EventType::UPDATE_ROWS, EventType::DELETE_ROWS], true)) {
                self::assertNotNull($map);
                self::assertSame($map->tableId, $event->data->tableId);
                self::assertSame($map->columnCount, $event->data->columnCount);
                self::assertSame($event->type === EventType::UPDATE_ROWS, $event->data->afterBitmap !== null);
                $types[] = $event->type;
            }
            if (!$sentDelete && count($types) === count($expected)) {
                self::assertSame($expected, $types, '历史事件顺序错误');
                // 在复制流仍打开时检查服务端实际协商的压缩状态。
                $status = $sql->query("SELECT s.VARIABLE_VALUE AS compressed
                    FROM performance_schema.threads t
                    JOIN performance_schema.status_by_thread s USING (THREAD_ID)
                    WHERE t.PROCESSLIST_COMMAND = 'Binlog Dump' AND s.VARIABLE_NAME = 'Compression'");
                self::assertCount(1, $status);
                self::assertSame($this->config->isCompress() ? 'ON' : 'OFF', $status[0]['compressed']);
                $sql->query("DELETE FROM {$table} WHERE id = 2");
                $sentDelete = true;
                $expected[] = EventType::DELETE_ROWS;
            }
            if ($event->type === EventType::HEARTBEAT && $sentDelete && count($types) >= count($expected)) {
                self::assertSame($expected, $types, '实时删除事件顺序错误');
                self::assertSame([2, 3, 2, 2], $widths);
                self::assertSame($cdc->getCheckpoint()->file, $event->data->file);
                return;
            }
        }
        self::fail('收到实时删除事件和心跳前复制流已结束');
    }

    /** 参考 Maxwell 的跨表事务中断场景，验证从原位点重读的事件顺序与身份。 */
    public function testReplayAfterInterruptingTwoTableTransaction(): void
    {
        $this->runInCoroutine(function (): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $a = 'left_' . bin2hex(random_bytes(6));
            $b = 'right_' . bin2hex(random_bytes(6));
            try {
                $sql->query("CREATE TABLE {$a} (id INT PRIMARY KEY)");
                $sql->query("CREATE TABLE {$b} (id INT PRIMARY KEY)");
                $sql->query('SET SESSION binlog_rows_query_log_events = ON');
                $source = $sql->query('SELECT @@global.binlog_checksum AS algo, @@global.gtid_mode AS mode,
                    @@server_uuid AS uuid, VERSION() AS version')[0];
                $type = $source['mode'] === 'ON' ? EventType::GTID : EventType::ANONYMOUS_GTID;
                $checksum = $source['algo'] === 'CRC32' ? Checksum::CRC32 : Checksum::NONE;
                $cdc = new MysqlCdc($this->config);
                $checkpoint = $cdc->initialize();
                $queries = ["INSERT INTO {$a} VALUES (222)", "INSERT INTO {$b} VALUES (333)"];
                $sql->query('BEGIN');
                foreach ($queries as $query) {
                    $sql->query($query);
                }
                $sql->query('COMMIT');

                $first = null;
                foreach ([true, false] as $interrupt) {
                    $tables = $statements = [];
                    $gtid = $map = $xid = null;
                    foreach ($cdc->events(StartupMode::RESUME) as $event) {
                        self::assertSame($checksum, $event->checksum);
                        if ($event->type === EventType::FORMAT_DESCRIPTION) {
                            self::assertSame($source['version'], $event->data->serverVersion);
                        } elseif ($event->type === $type) {
                            $gtid = $event->data;
                            if ($type === EventType::GTID) {
                                self::assertSame($source['uuid'], $gtid->sid);
                                self::assertGreaterThan(0, $gtid->gno);
                            }
                        } elseif ($event->type === EventType::ROWS_QUERY) {
                            $statements[] = $event->data->sql;
                        } elseif ($event->type === EventType::TABLE_MAP) {
                            $map = $event->data;
                        } elseif ($event->type === EventType::WRITE_ROWS) {
                            self::assertNotNull($gtid);
                            self::assertNotNull($map);
                            self::assertSame($map->tableId, $event->data->tableId);
                            $tables[] = $map->table;
                            if ($interrupt) {
                                $first = $gtid;
                                break;
                            }
                        } elseif ($event->type === EventType::XID) {
                            $xid = $event->data->xid;
                            break;
                        } elseif ($event->type === EventType::HEARTBEAT) {
                            self::fail('未收到完整的跨表事务');
                        }
                    }
                    self::assertSame($interrupt ? [$a] : [$a, $b], $tables);
                    self::assertSame($interrupt ? [$queries[0]] : $queries, $statements);
                    self::assertEquals($first, $gtid);
                    self::assertSame($interrupt, $xid === null);
                    self::assertEquals($checkpoint, $cdc->getCheckpoint());
                }
            } finally {
                $sql->query('ROLLBACK');
                $sql->query("DROP TABLE IF EXISTS {$a}, {$b}");
                $sql->close();
            }
        });
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testMissingBinlogDoesNotOverwriteCheckpoint(bool $compress): void
    {
        $this->config->setCompress($compress);
        $this->runInCoroutine(function (): void {
            $cdc = new MysqlCdc($this->config);
            $cdc->initialize();
            $db = new PDO('sqlite:' . $this->config->getSqlitePath());
            $db->exec("UPDATE cdc_checkpoint SET binlog_file = 'missing.000000'");

            $this->expectException(CheckpointException::class);
            $this->expectExceptionMessage('missing.000000');
            try {
                $cdc->initialize();
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::BINLOG_PURGED, $error->reason);
                throw $error;
            } finally {
                self::assertSame('missing.000000', $db->query('SELECT binlog_file FROM cdc_checkpoint')->fetchColumn());
            }
        });
    }
}
