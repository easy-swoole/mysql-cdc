<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\Binlog\Payload\ZstdFrame;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use EasySwoole\MysqlCdc\Schema\IdentifierCase;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Protocol\Connection;

/** @internal 仅负责短连接上的源端查询与准入，不发布断点。 */
final class SourceInspector
{
    public static function inspect(
        Config $config, bool $selectDatabase, callable $operation, ?TransportFailure $transport = null,
    ): Checkpoint|StreamStart {
        if ($config->getDatabase() === '') {
            throw new \InvalidArgumentException('请指定订阅的 database');
        }
        $client = clone $config;
        $client->setCharset('utf8mb4');
        if (!$selectDatabase) {
            // 订阅库可能已删除，需要先重放 DROP DATABASE。
            $client->setDatabase('');
        }
        try {
            return self::withConnection($client, $operation, $transport);
        } catch (MySqlException $error) {
            throw new BootstrapException('启动时访问 MySQL 失败：' . $error->getMessage(), 0, $error);
        }
    }

    /** 字典工作连接必须与主查询指向同一实例。只有主查询对外显示建连阶段。 */
    public static function withConnection(
        Config $client, callable $operation, ?TransportFailure $transport, ?array $expectedSource = null,
    ): mixed {
        $connection = new Connection($client);
        try {
            TransportFailure::connect($transport, $connection->connect(...), worker: $expectedSource !== null);
            $source = self::source($connection, $client);
            if ($expectedSource !== null) {
                self::checkWorkerSource($expectedSource, $source);
            } elseif ($client->getServerId() === (int) $source['source_id']) {
                throw new \InvalidArgumentException('复制客户端 serverId 不能与源库相同');
            }
            return $operation($connection, $source, $client);
        } finally {
            $connection->close();
        }
    }

    public static function resume(
        Config $config, Connection $connection, array $source, StartupSnapshot $snapshot, bool $allowSwitch,
    ): StreamStart {
        $checkpoint = $snapshot->checkpoint;
        $lowerCaseTableNames = (int) $source['lower_case_table_names'];
        $database = $config->getDatabase();
        $changed = $checkpoint->serverUuid !== $source['uuid'];
        if ($changed && (!$config->isGtidMode() || !$allowSwitch)) {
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
            $set = $snapshot->gtidSet();
            if ($set->hasTags() && ServerVersion::number($source['version']) < 80300) {
                throw new BootstrapException('候选版本不支持带标签的 GTID 集合');
            }
            $state = $connection->query('SELECT @@GLOBAL.gtid_executed AS executed, @@GLOBAL.gtid_purged AS purged')[0];
            self::verify($config->getHost() . ':' . $config->getPort(), $set,
                GtidSet::parse($state['executed']), GtidSet::parse($state['purged']));
            $logs = $connection->query('SHOW BINARY LOGS');
        } else {
            $logs = self::checkPosition($connection, $checkpoint);
        }
        return new StreamStart($snapshot, $source['uuid'], $config->address(), $logs);
    }

    /** 先判定必要日志是否已清理，再检查节点是否包含已确认历史。 */
    public static function verify(string $address, GtidSet $covered, GtidSet $executed, GtidSet $purged): void
    {
        $lost = $purged->subtract($covered);
        if (!$lost->isEmpty()) {
            throw new CheckpointException(CheckpointError::BINLOG_PURGED, "{$address} 已清理必要 GTID：{$lost}");
        }
        $missing = $covered->subtract($executed);
        if (!$missing->isEmpty()) {
            throw new CheckpointException(CheckpointError::GTID_MISSING, "{$address} 缺少已确认 GTID：{$missing}");
        }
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
            || !in_array($source['row_options'], ['', 'PARTIAL_JSON'], true)) {
            throw new BootstrapException('需要 ROW、允许的行镜像和已支持的 binlog_row_value_options');
        }
        if ((int) $source['compression'] !== 0 && !ZstdFrame::available()) {
            throw new BootstrapException('压缩事务需要支持增量解压的 ext-zstd');
        }
        if ($config->isGtidMode()) {
            $updates = ServerVersion::usesSourceTerminology($source['version'])
                ? 'log_replica_updates' : 'log_slave_updates';
            $mode = $connection->query("SELECT @@GLOBAL.gtid_mode AS mode, @@GLOBAL.{$updates} AS log_updates")[0];
            if ($mode['mode'] !== 'ON' || !(int) $mode['log_updates']) {
                throw new BootstrapException('GTID 模式要求 gtid_mode=ON 并记录上游事务');
            }
        }
        return $source;
    }

    public static function checkPosition(Connection $connection, Checkpoint $checkpoint): array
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

    public static function position(Connection $connection, string $sql): array
    {
        $row = $connection->query($sql)[0] ?? throw new BootstrapException('未获取到源库 binlog 位点');
        return [$row['File'], (int) $row['Position']];
    }
}
