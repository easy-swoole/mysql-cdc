<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;

/** @internal 一次串行订阅。解码器管理读取位置，只有已确认的空事务可以延迟落盘。 */
final class SubscriptionSession
{
    private const EMPTY_BATCH = 1000;
    private const FLUSH_NS = 1_000_000_000;
    private bool $stopping = false;

    public readonly BinlogHistory $history;

    public function __construct(private readonly bool $allowPartialRowImages = false)
    {
        $this->history = new BinlogHistory();
    }

    public function stop(): void
    {
        $this->stopping = true;
    }

    /** @param iterable<Event> $events */
    public function run(
        Checkpoint|StartupSnapshot $checkpoint, iterable $events, CheckpointStore $store, callable $callback,
    ): void {
        if ($this->stopping) {
            return;
        }
        $snapshot = StartupSnapshot::from($checkpoint);
        $checkpoint = $snapshot->checkpoint;
        $history = $this->history;
        $file = $checkpoint->file;
        $confirmedDigest = null;
        $position = $checkpoint->position;
        $timestamp = $checkpoint->eventTimestamp;
        $confirmed = null;
        $count = 0;
        $deadline = 0;
        foreach ((new SchemaDecoder($snapshot))->stream($history->track($checkpoint, $events)) as $item) {
            if ($this->stopping) {
                break;
            }
            if ($item instanceof Transaction) {
                // 在事务边界冻结摘要，心跳或下一笔事务的部分事件不能进入本次确认。
                $confirmedDigest = $history->digest;
                if (!$item->isXa() && !$item->getEvents()) {
                    if (++$count === 1) {
                        $deadline = hrtime(true) + self::FLUSH_NS;
                    }
                    $confirmed = $item;
                    if ($count < self::EMPTY_BATCH && hrtime(true) < $deadline) {
                        continue;
                    }
                } else {
                    $confirmed = $this->deliver($item, $store, $callback);
                }
            } elseif ($history->file !== $file) {
                $timestamp = $confirmed?->getTimestamp() ?? $timestamp;
                $store->rotate($checkpoint->serverUuid, $file, $position, $history->file, $history->fileStart, $timestamp, $history->digest);
                $file = $history->file;
                $position = $history->fileStart;
                $confirmed = null;
                $count = 0;
                continue;
            } elseif ($confirmed === null || hrtime(true) < $deadline) {
                // 心跳等事件只负责检查刷新期限，自身的位置不能用于恢复。
                continue;
            }
            $store->advance($confirmed, $file, $position, $checkpoint->lowerCaseTableNames, $confirmedDigest);
            $file = $confirmed->getBinlogFile();
            $position = $confirmed->getEndPosition();
            $timestamp = $confirmed->getTimestamp();
            $confirmed = null;
            $count = 0;
            unset($item);
            if ($this->stopping) {
                return;
            }
        }
        // 正常停止只刷新之前完整的空事务。异常直接向外传播，未确认的事务从断点重读。
        if ($confirmed !== null) {
            $store->advance($confirmed, $file, $position, $checkpoint->lowerCaseTableNames, $confirmedDigest);
        }
    }

    private function deliver(Transaction $tx, CheckpointStore $store, callable $callback): Transaction
    {
        if ($tx->xaPhase?->usesPreparedBranch()) {
            $tx = $store->restoreXa($tx);
        }
        // 检查准备段以及从 SQLite 恢复的结束段，防止切换配置后绕过严格模式。
        if (!$this->allowPartialRowImages) {
            foreach ($tx->getEvents() as $event) {
                if (($event->getBefore() !== null && !$event->isBeforeImageComplete())
                    || ($event->getAfter() !== null && !$event->isAfterImageComplete())) {
                    throw new BinlogException("{$tx->getBinlogFile()}:{$tx->getEndPosition()} "
                        . "{$event->getDatabase()}.{$event->getTable()} 行镜像不完整");
                }
            }
        }
        if ($tx->xaPhase !== XaPhase::PREPARE && $tx->getEvents()) {
            $callback($tx);
        }
        return $tx;
    }
}
