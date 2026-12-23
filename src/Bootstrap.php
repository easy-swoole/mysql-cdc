<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use Closure;
use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\BinlogScanner;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\GtidBaseline;
use EasySwoole\MysqlCdc\Binlog\GtidSet;
use EasySwoole\MysqlCdc\Binlog\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\GtidLocator;
use EasySwoole\MysqlCdc\Binlog\QueryClassifier;
use EasySwoole\MysqlCdc\Binlog\SubscriptionSchema;
use EasySwoole\MysqlCdc\Binlog\ViewChangeGroup;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\IdentifierCase;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Protocol\Connection;

/** @internal 在持有订阅锁期间采集或校验断点，只在启动时连接源库。 */
final class Bootstrap
{
    private const SNAPSHOT_SESSION = "SET SESSION sql_quote_show_create = 1, SESSION sql_mode = ''";

    public static function initialize(
        Config $config, CheckpointStore $store, StartupMode $mode, ?BinlogHistory $history = null,
        ?SubscriptionRetry $retry = null,
    ): StartupSnapshot {
        $snapshot = $store->loadSnapshot();
        if ($snapshot === null && $mode === StartupMode::RESUME) {
            throw new CheckpointException(CheckpointError::NOT_FOUND, '没有可恢复的订阅断点');
        }
        if ($snapshot !== null) {
            // 已见旧断点，即使本次建连失败也绝不能退回首次 AUTO。
            $retry?->checkpointSeen($snapshot->checkpoint);
        }
        do {
            if ($retry && $config->isGtidMode()) {
                $retry->targetUuid = null;
                $retry->sources->select($config, $snapshot?->checkpoint);
            }
            try {
                $result = self::start($config, $store, $snapshot, $history, retry: $retry);
                break;
            } catch (CheckpointException $error) {
                if ($error->reason !== CheckpointError::GTID_MISSING || !$retry?->sources->next(true)) {
                    throw $error;
                }
            }
        } while (true);
        if ($snapshot === null) {
            $retry?->checkpointSeen($result->checkpoint);
        }
        return $result;
    }

    public static function reset(Config $config, CheckpointStore $store, ?GtidIdentifier $afterGtid = null): Checkpoint
    {
        return self::start($config, $store, null, null, replace: true, afterGtid: $afterGtid)->checkpoint;
    }

    public static function syncSchema(Config $config, CheckpointStore $store): Checkpoint
    {
        $old = $store->loadSnapshot() ?? throw new CheckpointException(CheckpointError::NOT_FOUND, '没有可刷新的断点');
        return self::start($config, $store, $old, null, refresh: true)->checkpoint;
    }

    private static function start(
        Config $config, CheckpointStore $store, ?StartupSnapshot $snapshot, ?BinlogHistory $history,
        bool $replace = false, bool $refresh = false, ?GtidIdentifier $afterGtid = null,
        ?SubscriptionRetry $retry = null,
    ): StartupSnapshot {
        if ($config->getDatabase() === '') {
            throw new \InvalidArgumentException('请指定订阅的 database');
        }
        $checkpoint = $snapshot?->checkpoint;
        if ($checkpoint && ($checkpoint->gtidSet !== null) !== $config->isGtidMode()) {
            throw new CheckpointException(CheckpointError::GTID_MODE_CHANGED, '断点与 GTID 模式不一致，请显式重建起点');
        }
        // 恢复时目标库可能已被删除，需要先重放 DROP DATABASE 及其后的日志。
        $database = $config->getDatabase();
        $config = clone $config;
        $config->setCharset('utf8mb4');
        if ($checkpoint !== null && !$refresh) {
            $config->setDatabase('');
        }
        $connection = new Connection($config);
        try {
            SubscriptionRetry::connect($retry, $connection->connect(...));
            $source = self::source($connection, $config);
            if ($config->getServerId() === (int) $source['source_id']) {
                throw new \InvalidArgumentException('复制客户端 serverId 不能与源库相同');
            }
            $lowerCaseTableNames = (int) $source['lower_case_table_names'];
            if ($checkpoint !== null) {
                $changed = $checkpoint->serverUuid !== $source['uuid'];
                if ($changed && (!$config->isGtidMode() || !$retry)) {
                    throw new CheckpointException(CheckpointError::SERVER_CHANGED, '断点所属的 MySQL 实例与当前订阅不一致');
                }
                $database = IdentifierCase::databaseOrTable($database, $lowerCaseTableNames === 1);
                if ($checkpoint->database !== $database) {
                    throw new CheckpointException(CheckpointError::DATABASE_CHANGED, '断点所属的数据库与当前订阅不一致');
                }
                if ($checkpoint->lowerCaseTableNames !== $lowerCaseTableNames) {
                    throw new CheckpointException(CheckpointError::CASE_MODE_CHANGED, '源库 lower_case_table_names 与断点不一致');
                }
                if ($changed) {
                    $set = GtidSet::parse($checkpoint->gtidSet);
                    if ($set->hasTags() && ServerVersion::number($source['version']) < 80300) {
                        throw new BootstrapException('候选版本不支持带标签的 GTID 集合');
                    }
                    $state = $connection->query('SELECT @@GLOBAL.gtid_executed AS executed, @@GLOBAL.gtid_purged AS purged')[0];
                    SubscriptionSources::verify($config->getHost() . ':' . $config->getPort(), $set,
                        GtidSet::parse($state['executed']), GtidSet::parse($state['purged']));
                    $history?->rememberFiles($connection->query('SHOW BINARY LOGS'));
                    $retry->targetUuid = $source['uuid'];
                    return $snapshot;
                }
                $logs = self::checkPosition($connection, $checkpoint);
                $history?->rememberFiles($logs);
                if (!$refresh) {
                    return $snapshot;
                }
            }

            $version = ServerVersion::number($source['version'])
                ?? throw new BootstrapException("无法识别源版本：{$source['version']}");
            $sql = $version >= 80400 ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
            // 专用采集连接使用固定引号和转义规则，避免受源库默认 SQL_MODE 影响。
            $connection->query(self::SNAPSHOT_SESSION);
            $baseline = $config->isGtidMode() && !$refresh ? new GtidBaseline() : null;
            if ($afterGtid !== null) {
                $scanner = new BinlogScanner($config, $source['uuid']);
                $logs = $connection->query('SHOW BINARY LOGS');
                $locator = new GtidLocator($scanner, $logs);
                $boundary = $locator->locate($afterGtid, baseline: $baseline);
            }
            // 记录采集前的起点。结束时只允许同一文件内可验证的普通行事务和独立视图变更。
            $before = self::position($connection, $sql);
            if ($config->isCheckCascadingForeignKeys()) {
                $cascade = $connection->query("SELECT TABLE_NAME, CONSTRAINT_NAME FROM information_schema.REFERENTIAL_CONSTRAINTS
                    WHERE CONSTRAINT_SCHEMA = DATABASE() AND (UPDATE_RULE IN ('CASCADE','SET NULL')
                        OR DELETE_RULE IN ('CASCADE','SET NULL')) LIMIT 1");
                if ($cascade) {
                    throw new BootstrapException("级联外键可能缺少行事件：{$cascade[0]['TABLE_NAME']}.{$cascade[0]['CONSTRAINT_NAME']}");
                }
            }
            $reader = new SchemaSnapshotReader($connection->query(...),
                static function (Closure $read) use ($config, $source, $retry): void {
                    $worker = new Connection(clone $config);
                    try {
                        SubscriptionRetry::connect($retry, $worker->connect(...), worker: true);
                        self::checkWorkerSource($source, self::source($worker, $config));
                        $worker->query(self::SNAPSHOT_SESSION);
                        $read($worker->query(...));
                    } finally {
                        $worker->close();
                    }
                });
            [$tables, $metadata] = $reader->read($version);
            [$file, $position] = $before;
            [$lastFile, $end] = self::position($connection, $sql);
            if ($lastFile !== $file || $end < $position) {
                throw new BootstrapException('采集表结构期间 binlog 发生轮转或回退，请重新初始化');
            }
            if ($afterGtid !== null) {
                $checkpoint = new Checkpoint(
                    $source['uuid'], $source['db_name'], $boundary->file, $boundary->end, $tables, $metadata,
                    $lowerCaseTableNames, lastGtid: (string) $afterGtid,
                    gtidSet: $baseline?->value(), sourceAddress: $baseline ? $config->address() : null,
                );
                // 查找上限 H 不变，E 至 P1 只用最新清单判断相邻文件和旧文件最终长度。
                self::verifyReset($connection, $scanner, $checkpoint, $logs[array_key_last($logs)], $file, $position, $end);
            } else {
                $checkpoint = new Checkpoint(
                    $source['uuid'], $source['db_name'], $file, $position, $tables, $metadata, $lowerCaseTableNames,
                );
                if ($position < $end) {
                    // 只验证采集期间的写入。发布 P0 后，正式流从 P0 交付这些事务。
                    $scanner = new BinlogScanner($config, $source['uuid'], $retry);
                    $events = $scanner->range($checkpoint, $file, $end, DecodeMode::SCHEMA);
                    self::verifySchema($checkpoint, [], $file, $position, $events);
                }
                if ($baseline) {
                    // 窗口内写入留在正式流。即使 P0 = P1 也要从文件头重建集合。
                    $scanner = new BinlogScanner($config, $source['uuid'], $retry);
                    $baseline->scan($scanner->file($file, $position, new BinlogHistory()), $file, $position);
                    $checkpoint = new Checkpoint($source['uuid'], $source['db_name'], $file, $position,
                        $tables, $metadata, $lowerCaseTableNames, gtidSet: $baseline->value(), sourceAddress: $config->address());
                }
            }
        } catch (MySqlException $error) {
            throw new BootstrapException('启动时访问 MySQL 失败：' . $error->getMessage(), 0, $error);
        } finally {
            $connection->close();
        }
        if ($refresh) {
            return new StartupSnapshot($store->refreshSchema($snapshot->checkpoint, $checkpoint));
        }
        return $store->initialize($checkpoint, $replace);
    }

    /** @internal 所有采集连接必须指向同一源及字典。 */
    public static function checkWorkerSource(array $source, array $worker): void
    {
        foreach (['uuid', 'source_id', 'db_name', 'version', 'lower_case_table_names'] as $field) {
            if ($source[$field] !== $worker[$field]) {
                throw new BootstrapException("表结构采集连接的 {$field} 与主连接不一致");
            }
        }
    }

    private static function verifyReset(
        Connection $connection, BinlogScanner $scanner, Checkpoint $checkpoint, array $upper,
        string $file, int $position, int $end,
    ): void {
        $current = self::checkPosition($connection, $checkpoint);
        $names = array_column($current, 'Log_name');
        $h = array_search($upper['Log_name'], $names, true);
        $p0 = array_search($file, $names, true);
        if ($h === false || $p0 === false || $p0 < $h
            || ($p0 === $h && $position < (int) $upper['File_size'])) {
            throw BinlogHistory::mismatch($file, $position);
        }
        if ($checkpoint->file === $file && $checkpoint->position === $end) {
            return;
        }
        $events = $scanner->range($checkpoint, $file, $end, DecodeMode::SCHEMA);
        self::verifySchema($checkpoint, $current, $file, $position, $events);
    }

    /** @internal 从 E 到 P1 共用一次连续扫描。P0 前判断适用性，之后执行采集窗口规则。 */
    public static function verifySchema(
        Checkpoint $from, array $logs, string $file, int $position, iterable $events,
    ): void {
        $history = new BinlogHistory();
        $history->rememberFiles($logs);
        $schema = null;
        $version = null;
        $view = new ViewChangeGroup();
        $reached = $from->file === $file && $from->position === $position;
        foreach ($history->track($from, $events) as $event) {
            $type = $event->type;
            if ($type === EventType::FORMAT_DESCRIPTION) {
                $version = ServerVersion::number($event->data->serverVersion)
                    ?? throw new BootstrapException("无法识别源版本：{$event->data->serverVersion}");
            }
            if ($type->isHeartbeat()) {
                continue;
            }
            $location = "{$history->file}:{$event->nextPosition}";
            try {
                $viewChange = $view->accept($event);
                if ($type === EventType::ROTATE) {
                    continue;
                }
                if ($reached) {
                    // 从 P0 直接读取时，源端仍会先发送起始格式描述。
                    if (!$viewChange && $type !== EventType::FORMAT_DESCRIPTION) {
                        self::checkConcurrentWrite($event);
                    }
                    continue;
                }
                if ($type === EventType::QUERY) {
                    $schema ??= new SubscriptionSchema(new StartupSnapshot($from));
                    if ($schema->affectsStructure($event->data, $version)) {
                        throw new BootstrapException('目标 GTID 之后存在相关 DDL，当前表结构不适用于该位置');
                    }
                } elseif (!$viewChange && !in_array($type, [
                    EventType::FORMAT_DESCRIPTION, EventType::GTID, EventType::GTID_TAGGED,
                    EventType::ANONYMOUS_GTID, EventType::STOP, EventType::PREVIOUS_GTIDS,
                    EventType::TABLE_MAP, EventType::ROWS_QUERY, EventType::WRITE_ROWS,
                    EventType::UPDATE_ROWS, EventType::DELETE_ROWS, EventType::XID, EventType::XA_PREPARE,
                ], true)) {
                    throw new BootstrapException('无法确认目标 GTID 后的事件是否影响结构');
                }
            } catch (SchemaException | BootstrapException $error) {
                throw new BootstrapException("{$location} " . $error->getMessage(), 0, $error);
            }
            $reached = $history->file === $file && $event->nextPosition === $position;
            if ($reached) {
                $view->finish();
                $view = new ViewChangeGroup();
            }
        }
        $view->finish();
        if (!$reached || $history->file !== $file) {
            throw BinlogHistory::mismatch($file, $position);
        }
    }

    /** 视图变更组另行检查，其他事件仅放行普通 ROW 事务。 */
    private static function checkConcurrentWrite(Event $event): void
    {
        $safe = match ($event->type) {
            EventType::GTID, EventType::GTID_TAGGED, EventType::ANONYMOUS_GTID,
            EventType::TABLE_MAP, EventType::ROWS_QUERY, EventType::WRITE_ROWS,
            EventType::UPDATE_ROWS, EventType::DELETE_ROWS, EventType::XID => true,
            EventType::QUERY => $event->data->errorCode === 0
                && QueryClassifier::transactionControl($event->data->sql) !== null,
            default => false,
        };
        if (!$safe) {
            throw new BootstrapException('采集期间存在 DDL、XA 或无法确认的事件，请重新初始化');
        }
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
        if ($config->isGtidMode()) {
            $mode = $connection->query('SELECT @@GLOBAL.gtid_mode AS mode, @@GLOBAL.log_slave_updates AS log_updates')[0];
            if ($mode['mode'] !== 'ON' || !(int) $mode['log_updates']) {
                throw new BootstrapException('GTID 模式要求 gtid_mode=ON 并记录上游事务');
            }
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
}
