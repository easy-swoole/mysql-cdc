<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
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

    public function stop(): void
    {
        $this->stopping = true;
    }

    /** @param iterable<Event> $events */
    public function run(Checkpoint $checkpoint, iterable $events, CheckpointStore $store, callable $callback): void
    {
        if ($this->stopping) {
            return;
        }
        $file = $checkpoint->file;
        $position = $checkpoint->position;
        $timestamp = $checkpoint->eventTimestamp;
        $confirmed = null;
        $count = 0;
        $deadline = 0;
        foreach ((new SchemaDecoder($checkpoint))->stream($events) as $item) {
            if ($this->stopping) {
                break;
            }
            if ($item instanceof Transaction) {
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
            } elseif ($item->type === EventType::ROTATE && $item->nextPosition !== 0 && !($item->flags & 0x20)) {
                // 连接时及切换后的模拟 ROTATE 不确认。真实轮转已通过组装器的事务边界检查。
                $rotate = $item->data;
                if (!is_int($rotate->position) || $rotate->position < 4 || $rotate->position > 0xffffffff) {
                    throw new BinlogException('轮转位点超出 COM_BINLOG_DUMP 支持范围');
                }
                $timestamp = $confirmed?->getTimestamp() ?? $timestamp;
                $store->rotate($checkpoint->serverUuid, $file, $position, $rotate->file, $rotate->position, $timestamp);
                $file = $rotate->file;
                $position = $rotate->position;
                $confirmed = null;
                $count = 0;
                continue;
            } elseif ($confirmed === null || hrtime(true) < $deadline) {
                // 心跳等事件只负责检查刷新期限，自身的位置不能用于恢复。
                continue;
            }
            $store->advance($confirmed, $file, $position, $checkpoint->lowerCaseTableNames);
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
            $store->advance($confirmed, $file, $position, $checkpoint->lowerCaseTableNames);
        }
    }

    private function deliver(Transaction $tx, CheckpointStore $store, callable $callback): Transaction
    {
        if ($tx->xaPhase === XaPhase::COMMIT) {
            $tx = $store->restoreXa($tx);
        }
        if ($tx->xaPhase !== XaPhase::PREPARE && $tx->getEvents()) {
            if ($callback($tx) instanceof \Generator) {
                throw new \LogicException('订阅回调必须同步完成，不能返回生成器');
            }
        }
        return $tx;
    }
}
