<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\IdentifierCase;
use EasySwoole\MysqlCdc\Schema\Parser\IndexParser;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Protocol\Connection;

/** @internal 在持有订阅锁期间采集或校验断点，只在启动时连接源库。 */
final class Bootstrap
{
    public static function initialize(
        Config $config, CheckpointStore $store, StartupMode $mode, ?BinlogHistory $history = null,
    ): StartupSnapshot {
        $snapshot = $store->loadSnapshot();
        if ($snapshot === null && $mode === StartupMode::RESUME) {
            throw new CheckpointException(CheckpointError::NOT_FOUND, '没有可恢复的订阅断点');
        }
        return self::start($config, $store, $snapshot, $history);
    }

    public static function reset(Config $config, CheckpointStore $store): Checkpoint
    {
        return self::start($config, $store, null, null, replace: true)->checkpoint;
    }

    private static function start(
        Config $config, CheckpointStore $store, ?StartupSnapshot $snapshot, ?BinlogHistory $history, bool $replace = false,
    ): StartupSnapshot {
        if ($config->getDatabase() === '') {
            throw new \InvalidArgumentException('请指定订阅的 database');
        }
        $checkpoint = $snapshot?->checkpoint;
        // 恢复时目标库可能已被删除，需要先重放 DROP DATABASE 及其后的日志。
        $database = $config->getDatabase();
        $config = clone $config;
        $config->setCharset('utf8mb4');
        if ($checkpoint !== null) {
            $config->setDatabase('');
        }
        $connection = new Connection($config);
        try {
            $connection->connect();
            $source = self::source($connection, $config);
            if ($config->getServerId() === (int) $source['source_id']) {
                throw new \InvalidArgumentException('复制客户端 serverId 不能与源库相同');
            }
            $lowerCaseTableNames = (int) $source['lower_case_table_names'];
            if ($checkpoint !== null) {
                if ($checkpoint->serverUuid !== $source['uuid']) {
                    throw new CheckpointException(CheckpointError::SERVER_CHANGED, '断点所属的 MySQL 实例与当前订阅不一致');
                }
                if ($lowerCaseTableNames === 1) {
                    $database = IdentifierCase::lower($database);
                }
                if ($checkpoint->database !== $database) {
                    throw new CheckpointException(CheckpointError::DATABASE_CHANGED, '断点所属的数据库与当前订阅不一致');
                }
                if ($checkpoint->lowerCaseTableNames !== $lowerCaseTableNames) {
                    throw new CheckpointException(CheckpointError::CASE_MODE_CHANGED, '源库 lower_case_table_names 与断点不一致');
                }
                $logs = self::checkPosition($connection, $checkpoint);
                // 常驻复制流在同一连接上完成校验，独立 initialize() 则在返回前完成。
                if ($history !== null) {
                    $history->rememberFiles($logs);
                } else {
                    $digest = (new ReplicationConnection($config))->inspect($checkpoint->serverUuid,
                        $checkpoint->file, $checkpoint->position, $checkpoint->position);
                    if ($digest !== $checkpoint->historyDigest) {
                        throw BinlogHistory::mismatch($checkpoint->file, $checkpoint->position);
                    }
                }
                return $snapshot;
            }

            $sql = version_compare($source['version'], '8.4', '>=')
                ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
            // 专用采集连接使用固定引号和转义规则，避免受源库默认 SQL_MODE 影响。
            $connection->query("SET SESSION sql_quote_show_create = 1, SESSION sql_mode = ''");
            [$major, $minor, $patch] = explode('.', $source['version']);
            $version = (int) $major * 10000 + (int) $minor * 100 + (int) $patch;
            // 记录采集前的起点。结束时只允许同一文件内可验证的普通行事务。
            $before = self::position($connection, $sql);
            if ($config->isCheckPendingXa() && $connection->query('XA RECOVER')) {
                throw new BootstrapException('源端存在待决 XA 分支，请在分支结束后重新采集起点');
            }
            if ($config->isCheckCascadingForeignKeys()) {
                $cascade = $connection->query("SELECT TABLE_NAME, CONSTRAINT_NAME FROM information_schema.REFERENTIAL_CONSTRAINTS
                    WHERE CONSTRAINT_SCHEMA = DATABASE() AND (UPDATE_RULE IN ('CASCADE','SET NULL')
                        OR DELETE_RULE IN ('CASCADE','SET NULL')) LIMIT 1");
                if ($cascade) {
                    throw new BootstrapException("级联外键可能缺少行事件：{$cascade[0]['TABLE_NAME']}.{$cascade[0]['CONSTRAINT_NAME']}");
                }
            }
            [$tables, $metadata] = self::tables($connection, $version);
            [$file, $position] = $before;
            [$lastFile, $end] = self::position($connection, $sql);
            if ($lastFile !== $file || $end < $position) {
                throw new BootstrapException('采集表结构期间 binlog 发生轮转或回退，请重新初始化');
            }
            $digest = (new ReplicationConnection($config))->inspect($source['uuid'], $file, $position, $end);
            $checkpoint = new Checkpoint(
                $source['uuid'], $source['db_name'], $file, $position, $tables, $metadata, $lowerCaseTableNames,
                historyDigest: $digest,
            );
        } catch (MySqlException $error) {
            throw new BootstrapException('启动时访问 MySQL 失败：' . $error->getMessage(), 0, $error);
        } finally {
            $connection->close();
        }
        return $store->initialize($checkpoint, $replace);
    }

    private static function source(Connection $connection, Config $config): array
    {
        $source = $connection->query('SELECT VERSION() AS version, DATABASE() AS db_name,
            @@server_uuid AS uuid, @@server_id AS source_id, @@global.log_bin AS enabled,
            @@global.lower_case_table_names AS lower_case_table_names,
            @@global.binlog_format AS log_format, @@global.binlog_row_image AS row_image,
            @@global.binlog_row_value_options AS row_options,
            @@global.binlog_transaction_compression AS compression')[0];
        if (!(int) $source['enabled']) {
            throw new BootstrapException('源库未开启 binlog');
        }
        if ($source['log_format'] !== 'ROW' || (!$config->isAllowPartialRowImages() && $source['row_image'] !== 'FULL')
            || $source['row_options'] !== '' || (int) $source['compression'] !== 0) {
            throw new BootstrapException('需要 ROW、完整行镜像、空 binlog_row_value_options 并关闭事务压缩');
        }
        return $source;
    }

    private static function checkPosition(Connection $connection, Checkpoint $checkpoint): array
    {
        $logs = $connection->query('SHOW BINARY LOGS');
        foreach ($logs as $log) {
            if ($log['Log_name'] === $checkpoint->file) {
                if ((int) $log['File_size'] < $checkpoint->position) {
                    throw new CheckpointException(CheckpointError::INVALID_POSITION, '断点超出 binlog 文件长度');
                }
                return $logs;
            }
        }
        throw new CheckpointException(CheckpointError::BINLOG_PURGED, "源库已缺失断点文件 {$checkpoint->file}，无法续读");
    }

    private static function position(Connection $connection, string $sql): array
    {
        $row = $connection->query($sql)[0] ?? throw new BootstrapException('未获取到源库 binlog 位点');
        return [$row['File'], (int) $row['Position']];
    }

    private static function tables(Connection $connection, int $version): array
    {
        $rows = $connection->query("SELECT t.TABLE_COLLATION, t.ENGINE, c.TABLE_NAME, c.COLUMN_NAME, c.ORDINAL_POSITION,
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
            if (!isset($tables[$name])) {
                $metadata['tables'][$name] = ['collation' => $row['TABLE_COLLATION'], 'indexes' => []];
                $engine = strtoupper($row['ENGINE']);
                if ($engine !== 'INNODB') {
                    $metadata['tables'][$name]['engine'] = $engine;
                }
            }
            unset($row['TABLE_NAME'], $row['TABLE_COLLATION'], $row['ENGINE']);
            $tables[$name][] = SnapshotCodec::normalizeDictionaryColumn($row);
        }
        // COLUMN_KEY 无法表示联合主键顺序，也不能区分部分唯一索引与显式主键。
        $indexes = $connection->query('SELECT TABLE_NAME, INDEX_NAME, INDEX_TYPE, NON_UNIQUE, COLUMN_NAME, SEQ_IN_INDEX, SUB_PART
            FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE()
            ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX');
        $byTable = [];
        foreach ($indexes as $index) {
            $table = $index['TABLE_NAME'];
            $name = $index['INDEX_NAME'];
            $byTable[$table][$name] ??= [
                'unique' => !(bool) $index['NON_UNIQUE'],
                'type' => $index['INDEX_TYPE'],
            ];
            $byTable[$table][$name]['columns'][] = $index['COLUMN_NAME'];
            if ($index['SUB_PART'] !== null) {
                $byTable[$table][$name]['prefixes'][$index['SEQ_IN_INDEX'] - 1] = (int) $index['SUB_PART'];
            }
        }
        foreach ($byTable as $table => $definitions) {
            $metadata['tables'][$table]['indexes'] = self::orderedIndexes($connection, (string) $table, $definitions, $version);
        }
        return [$tables, $metadata];
    }

    /** STATISTICS 不区分默认和显式算法，也没有多个唯一键的声明顺序。 */
    private static function orderedIndexes(Connection $connection, string $table, array $indexes, int $version): array
    {
        $quoted = str_replace('`', '``', $table);
        $ddl = $connection->query("SHOW CREATE TABLE `{$quoted}`")[0]['Create Table'];
        $ordered = [];
        foreach (IndexParser::fromShowCreate($ddl, $version) as $name => $declaration) {
            $index = $indexes[$name] ?? throw new BootstrapException("数据字典缺少索引：{$table}.{$name}");
            if ($declaration->explicitAlgorithm && in_array($declaration->kind, [IndexType::BTREE, IndexType::HASH], true)) {
                if ($declaration->kind->name !== $index['type']) {
                    throw new BootstrapException("索引算法与数据字典不一致：{$table}.{$name}");
                }
                $index['explicitAlgorithm'] = true;
            }
            $ordered[$name] = SnapshotCodec::decodeIndex($index)->toArray();
            unset($indexes[$name]);
        }
        if ($indexes) {
            throw new BootstrapException("建表语句缺少索引：{$table}." . array_key_first($indexes));
        }
        return $ordered;
    }
}
