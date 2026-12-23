<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\BinlogScanner;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\GtidLocator;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;

/** @internal 使用与订阅相同的处理器，直到目标之前的所有变化都留在工作库。 */
final class GtidSeek
{
    public static function run(
        Config $config, CheckpointStore $store, SubscriptionLock $lock, GtidIdentifier $gtid, ?callable $onMissingXa,
    ): Checkpoint {
        $session = SubscriptionSession::fromConfig($config);
        $start = Bootstrap::initialize($config, $store, StartupMode::RESUME);
        $session->history->rememberFiles($start->files);
        $snapshot = $start->snapshot;
        $old = $snapshot->checkpoint;
        $scanner = new BinlogScanner($config, $old->serverUuid);
        $locator = new GtidLocator($scanner, $session->history->files());
        $target = $locator->locate($gtid, $old);
        if ($old->file === $target->file && $old->position === $target->start) {
            return $old;
        }

        $path = $lock->createWorkFile();
        $stage = new CheckpointStore($path);
        try {
            $stage->stage($snapshot, $store->path);
            $events = $scanner->range($old, $target->file, $target->end, DecodeMode::FULL, $target->start);
            $tracker = $session->run($snapshot, $target->before($events, $session->history), $stage, null, $onMissingXa);
            $candidate = $stage->load();
            $stage->close();
            // FORMAT_DESCRIPTION 和 PREVIOUS_GTIDS 也占用物理位置，最后一笔事务不一定紧邻目标。
            $progress = $tracker->freeze($target->file, $target->start);
            $next = new Checkpoint($old->serverUuid, $old->database, $target->file, $target->start,
                $candidate->tables, $candidate->schemaMetadata, $old->lowerCaseTableNames,
                $old->createdAt, time(), $progress->timestamp, $progress->lastGtid,
                $progress->gtidSet, $progress->sourceAddress);
            $store->publish($old, $next, $path);
            return $next;
        } finally {
            $stage->close();
        }
    }
}
