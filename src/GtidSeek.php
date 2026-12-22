<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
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
        $session = new SubscriptionSession($config->isAllowPartialRowImages(), $config->isCheckCascadingForeignKeys(),
            limits: TransactionLimits::fromConfig($config));
        $snapshot = Bootstrap::initialize($config, $store, StartupMode::RESUME, $session->history);
        $old = $snapshot->checkpoint;
        $scanner = new BinlogScanner($config, $old->serverUuid);
        $locator = new GtidLocator($scanner, $session->history->files());
        $target = $locator->locate($gtid, $old);
        if ($old->file === $target->file && $old->position === $target->start) {
            if ($old->historyDigest !== $target->beforeDigest) {
                throw BinlogHistory::mismatch($old->file, $old->position);
            }
            return $old;
        }

        $path = $lock->createWorkFile();
        $stage = new CheckpointStore($path);
        try {
            $stage->stage($old, $store->path);
            $events = $scanner->range($old, $target->file, $target->end, DecodeMode::FULL, $target->start);
            $progress = $session->run($snapshot, $target->before($events, $session->history), $stage, null, $onMissingXa);
            $candidate = $stage->load();
            $stage->close();
            // FORMAT_DESCRIPTION 和 PREVIOUS_GTIDS 也占用物理位置，最后一笔事务不一定紧邻目标。
            $next = new Checkpoint($old->serverUuid, $old->database, $target->file, $target->start,
                $candidate->tables, $candidate->schemaMetadata, $old->lowerCaseTableNames,
                $old->createdAt, time(), $progress->timestamp(), $target->beforeDigest, $progress->lastGtid());
            $store->publish($old, $next, $path);
            return $next;
        } finally {
            $stage->close();
        }
    }
}
