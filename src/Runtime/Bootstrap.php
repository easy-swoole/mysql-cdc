<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\Mysqli\Protocol\Connection;

/** @internal 明确区分同源管理、新建起点和订阅尝试。源端操作结束后才写入本地。 */
final class Bootstrap
{
    public static function load(Config $config, CheckpointStore $store, StartupMode $mode): ?StartupSnapshot
    {
        $snapshot = $store->loadSnapshot();
        if ($snapshot === null && $mode === StartupMode::RESUME) {
            throw new CheckpointException(CheckpointError::NOT_FOUND, '没有可恢复的订阅断点');
        }
        if ($snapshot && ($snapshot->checkpoint->gtidSet !== null) !== $config->isGtidMode()) {
            throw new CheckpointException(CheckpointError::GTID_MODE_CHANGED, '断点与 GTID 模式不一致，请显式重建起点');
        }
        return $snapshot;
    }

    public static function initialize(Config $config, CheckpointStore $store, StartupMode $mode): StreamStart
    {
        $snapshot = self::loadForManagement($config, $store, $mode);
        return self::open($config, $store, $snapshot, allowSwitch: false);
    }

    /** 只选一次地址。后续检查、复制和扫描均沿用本次操作的配置副本。 */
    private static function loadForManagement(
        Config $config, CheckpointStore $store, StartupMode $mode,
    ): ?StartupSnapshot {
        $snapshot = self::load($config, $store, $mode);
        if ($snapshot !== null && $config->isGtidMode()) {
            (new SubscriptionSources())->select($config, $snapshot->checkpoint);
        }
        return $snapshot;
    }

    public static function open(
        Config $config, CheckpointStore $store, ?StartupSnapshot $snapshot,
        bool $allowSwitch, ?TransportFailure $transport = null,
    ): StreamStart {
        if ($snapshot !== null) {
            return SourceInspector::inspect($config, false, static fn(Connection $db, array $source) =>
                SourceInspector::resume($config, $db, $source, $snapshot, $allowSwitch), $transport);
        }
        $checkpoint = SourceInspector::inspect($config, true, static fn(Connection $db, array $source, Config $client) =>
            SnapshotBuilder::capture($db, $source, $client, $transport), $transport);
        return new StreamStart($store->initialize($checkpoint), $checkpoint->serverUuid, $config->address());
    }

    public static function reset(Config $config, CheckpointStore $store, ?GtidIdentifier $afterGtid = null): Checkpoint
    {
        $checkpoint = SourceInspector::inspect($config, true, static fn(Connection $db, array $source, Config $client) =>
            SnapshotBuilder::capture($db, $source, $client, afterGtid: $afterGtid));
        return $store->initialize($checkpoint, true)->checkpoint;
    }

    public static function syncSchema(Config $config, CheckpointStore $store): Checkpoint
    {
        $old = self::loadForManagement($config, $store, StartupMode::RESUME);
        $fresh = SourceInspector::inspect($config, true,
            static function (Connection $db, array $source, Config $client) use ($old): Checkpoint {
                SourceInspector::resume($client, $db, $source, $old, false);
                return SnapshotBuilder::capture($db, $source, $client, schemaOnly: true);
            });
        return $store->refreshSchema($old->checkpoint, $fresh)->checkpoint;
    }
}
