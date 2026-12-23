<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\SeekTarget;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;

/** @internal 使用与订阅相同的处理器，直到目标之前的所有变化都留在工作库。 */
final class Seek
{
    public static function run(
        Config $config, CheckpointStore $store, SubscriptionLock $lock, GtidIdentifier|BinlogPosition $at, ?callable $onMissingXa,
    ): Checkpoint {
        $session = SubscriptionSession::fromConfig($config, mode: ConsumptionMode::SEEK);
        $start = Bootstrap::initialize($config, $store, StartupMode::RESUME);
        $session->history->rememberFiles($start->files);
        $snapshot = $start->snapshot;
        $old = $snapshot->checkpoint;
        $scanner = new BinlogScanner($config, $old->serverUuid);
        if ($at instanceof GtidIdentifier) {
            $group = (new GtidLocator($scanner, $start->files))->locate($at, $old);
            $target = SeekTarget::located($group);
        } else {
            $target = SeekTarget::position($at, $old, $start->files);
        }
        if ($old->file === $target->file && $old->position === $target->start) {
            return $old;
        }

        $path = $lock->createWorkFile();
        $stage = new CheckpointStore($path);
        try {
            $stage->stage($store->path);
            $events = $scanner->range($old, $target->file, $target->limit, DecodeMode::FULL, $target->start);
            $tracker = $session->run($snapshot, $events, $stage, null, $onMissingXa, target: $target);
            // FORMAT_DESCRIPTION 和 PREVIOUS_GTIDS 也占用物理位置，最后一笔事务不一定紧邻目标。
            $progress = $tracker->freeze($target->file, $target->start);
            $next = $stage->stagedCheckpoint($old, $progress);
            $stage->close();
            $store->publish($old, $next, $path);
            return $next;
        } finally {
            $stage->close();
        }
    }
}
