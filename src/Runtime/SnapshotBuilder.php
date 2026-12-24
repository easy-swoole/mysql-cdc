<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use Closure;
use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidBaseline;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\TransactionLimits;
use EasySwoole\Mysqli\Protocol\Connection;

/** @internal 在同一实例固定起点，采集结构、验证窗口并重建起始集合。 */
final class SnapshotBuilder
{
    // 主连接和并行采集会话必须看到相同的物理列，8.0.30 起显式显示生成的不可见主键。
    private const SNAPSHOT_SESSION = "SET SESSION sql_quote_show_create = 1, SESSION sql_mode = ''"
        . " /*!80030 , SESSION show_gipk_in_create_table_and_information_schema = ON */";

    public static function capture(
        Connection $connection, array $source, Config $config, ?TransportFailure $transport = null,
        ?GtidIdentifier $afterGtid = null, bool $schemaOnly = false,
    ): Checkpoint {
        $lowerCaseTableNames = (int) $source['lower_case_table_names'];
        $scanner = new BinlogScanner($config, $source['uuid'], $transport);
        $version = ServerVersion::number($source['version'])
            ?? throw new BootstrapException("无法识别源版本：{$source['version']}");
        $sql = $version >= 80400 ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
        // 专用采集连接使用固定引号和转义规则，避免受源库默认 SQL_MODE 影响。
        $connection->query(self::SNAPSHOT_SESSION);
        $baseline = $config->isGtidMode() && !$schemaOnly ? new GtidBaseline() : null;
        if ($afterGtid !== null) {
            $logs = $connection->query('SHOW BINARY LOGS');
            $locator = new GtidLocator($scanner, $logs);
            $boundary = $locator->locate($afterGtid, baseline: $baseline);
        }
        // 记录采集前的起点。结束时只允许同一文件内可验证的普通行事务和独立视图变更。
        $before = SourceInspector::position($connection, $sql);
        [$tables, $metadata] = self::dictionary($connection, $source, $config, $transport, $version);
        [$file, $position] = $before;
        [$lastFile, $end] = SourceInspector::position($connection, $sql);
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
            $current = SourceInspector::checkPosition($connection, $checkpoint);
            SchemaVerifier::verifyReset($current, $scanner, $checkpoint, $logs[array_key_last($logs)],
                $file, $position, $end, TransactionLimits::fromConfig($config));
            return $checkpoint;
        }
        $checkpoint = new Checkpoint($source['uuid'], $source['db_name'], $file, $position,
            $tables, $metadata, $lowerCaseTableNames);
        if ($position < $end) {
            $events = $scanner->range($checkpoint, $file, $end, DecodeMode::SCHEMA);
            SchemaVerifier::verifySchema($checkpoint, [], $file, $position, $events, TransactionLimits::fromConfig($config));
        }
        if ($baseline === null) {
            return $checkpoint;
        }
        // 只累计到 P0。窗口内写入留给正式流。
        $baseline->scan($scanner->file($file, $position, new BinlogHistory()), $file, $position);
        return new Checkpoint($source['uuid'], $source['db_name'], $file, $position,
            $tables, $metadata, $lowerCaseTableNames, gtidSet: $baseline->value(), sourceAddress: $config->address());
    }

    private static function dictionary(
        Connection $connection, array $source, Config $config, ?TransportFailure $transport, int $version,
    ): array {
        if ($config->isCheckCascadingForeignKeys()) {
            $cascade = $connection->query("SELECT TABLE_NAME, CONSTRAINT_NAME FROM information_schema.REFERENTIAL_CONSTRAINTS
                WHERE CONSTRAINT_SCHEMA = DATABASE() AND (UPDATE_RULE IN ('CASCADE','SET NULL')
                    OR DELETE_RULE IN ('CASCADE','SET NULL')) LIMIT 1");
            if ($cascade) {
                throw new BootstrapException("级联外键可能缺少行事件：{$cascade[0]['TABLE_NAME']}.{$cascade[0]['CONSTRAINT_NAME']}");
            }
        }
        $reader = new SchemaSnapshotReader($connection->query(...),
            static function (Closure $read) use ($config, $source, $transport): void {
                SourceInspector::withConnection(clone $config, static function (Connection $worker) use ($read): void {
                    $worker->query(self::SNAPSHOT_SESSION);
                    $read($worker->query(...));
                }, $transport, $source);
            });
        return $reader->read($version, $config->isDetectImplicitIndexes());
    }
}
