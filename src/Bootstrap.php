<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\Mysqli\Protocol\Connection;
use RuntimeException;

/** 仅在启动期间使用普通查询连接。 */
final class Bootstrap
{
    public static function initialize(Config $config): Checkpoint
    {
        if ($config->getDatabase() === '') {
            throw new \InvalidArgumentException('请指定订阅的 database');
        }
        $store = new CheckpointStore($config->getSqlitePath());
        $connection = new Connection($config);
        try {
            $connection->connect();
            $source = self::source($connection);
            if ($config->getServerId() === (int) $source['source_id']) {
                throw new \InvalidArgumentException('复制客户端 serverId 不能与源库相同');
            }
            $checkpoint = $store->load();
            if ($checkpoint !== null) {
                if ($checkpoint->serverUuid !== $source['uuid'] || $checkpoint->database !== $source['db_name']) {
                    throw new RuntimeException('断点所属的 MySQL 实例或数据库与当前订阅不一致');
                }
                self::checkPosition($connection, $checkpoint);
                return $checkpoint;
            }

            $sql = version_compare($source['version'], '8.4', '>=')
                ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
            // 避免全局读锁。采集期间有写入或轮转时，拒绝保存无法确认的起点。
            $before = self::position($connection, $sql);
            [$tables, $metadata] = self::tables($connection);
            if ($before !== self::position($connection, $sql)) {
                throw new RuntimeException('采集表结构期间 binlog 位点发生变化，请重新初始化');
            }
            [$file, $position] = $before;
            $checkpoint = new Checkpoint($source['uuid'], $source['db_name'], $file, $position, $tables, $metadata);
            $store->initialize($checkpoint);
            return $checkpoint;
        } finally {
            $connection->close();
        }
    }

    private static function source(Connection $connection): array
    {
        $source = $connection->query('SELECT VERSION() AS version, DATABASE() AS db_name,
            @@server_uuid AS uuid, @@server_id AS source_id, @@global.log_bin AS enabled,
            @@global.binlog_format AS log_format, @@global.binlog_row_image AS row_image,
            @@global.binlog_row_value_options AS row_options,
            @@global.binlog_transaction_compression AS compression')[0];
        if (!(int) $source['enabled']) {
            throw new RuntimeException('源库未开启 binlog');
        }
        if ($source['log_format'] !== 'ROW' || $source['row_image'] !== 'FULL'
            || $source['row_options'] !== '' || (int) $source['compression'] !== 0) {
            throw new RuntimeException('需要 ROW、完整行镜像、空 binlog_row_value_options 并关闭事务压缩');
        }
        return $source;
    }

    private static function checkPosition(Connection $connection, Checkpoint $checkpoint): void
    {
        foreach ($connection->query('SHOW BINARY LOGS') as $log) {
            if ($log['Log_name'] === $checkpoint->file) {
                if ((int) $log['File_size'] < $checkpoint->position) {
                    throw new RuntimeException('断点超出 binlog 文件长度');
                }
                return;
            }
        }
        throw new RuntimeException("源库已缺失断点文件 {$checkpoint->file}，无法续读");
    }

    private static function position(Connection $connection, string $sql): array
    {
        $row = $connection->query($sql)[0] ?? throw new RuntimeException('未获取到源库 binlog 位点');
        return [$row['File'], (int) $row['Position']];
    }

    private static function tables(Connection $connection): array
    {
        $rows = $connection->query("SELECT t.TABLE_COLLATION, c.TABLE_NAME, c.COLUMN_NAME, c.ORDINAL_POSITION,
                c.COLUMN_TYPE, c.IS_NULLABLE, c.COLUMN_KEY, c.CHARACTER_SET_NAME,
                c.COLLATION_NAME, c.EXTRA, c.GENERATION_EXPRESSION
            FROM information_schema.COLUMNS c
            JOIN information_schema.TABLES t USING (TABLE_SCHEMA, TABLE_NAME)
            WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE'
            ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION");
        $tables = [];
        $metadata = [
            'collation' => $connection->query('SELECT @@collation_database AS db_collation')[0]['db_collation'],
            'tables' => [],
        ];
        foreach ($rows as $row) {
            $name = $row['TABLE_NAME'];
            $metadata['tables'][$name] ??= ['collation' => $row['TABLE_COLLATION'], 'indexes' => []];
            unset($row['TABLE_NAME'], $row['TABLE_COLLATION']);
            $tables[$name][] = $row;
        }
        // COLUMN_KEY 无法表示联合主键顺序，也不能区分部分唯一索引与显式主键。
        $indexes = $connection->query('SELECT TABLE_NAME, INDEX_NAME, NON_UNIQUE, COLUMN_NAME, SEQ_IN_INDEX, SUB_PART
            FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE()
            ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX');
        foreach ($indexes as $index) {
            $table = $index['TABLE_NAME'];
            $name = $index['INDEX_NAME'];
            $metadata['tables'][$table]['indexes'][$name]['unique'] = !(bool) $index['NON_UNIQUE'];
            $metadata['tables'][$table]['indexes'][$name]['columns'][] = $index['COLUMN_NAME'];
            if ($index['SUB_PART'] !== null) {
                $metadata['tables'][$table]['indexes'][$name]['prefixes'][$index['SEQ_IN_INDEX'] - 1] = (int) $index['SUB_PART'];
            }
        }
        return [$tables, $metadata];
    }
}
