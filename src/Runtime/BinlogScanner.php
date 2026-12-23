<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use Generator;

/** @internal 只读有限区间。正常 EOF 必须发生在终点之后，连接异常原样传播。 */
final class BinlogScanner
{
    private readonly Config $config;

    public function __construct(
        Config $config, private readonly string $uuid, private readonly ?TransportFailure $transport = null,
    ) {
        $this->config = clone $config;
        $this->config->setDatabase('');
    }

    /** GTID 定位需要从位置 4 读取文件头。 */
    public function file(string $file, int $limit, BinlogHistory $history): Generator
    {
        $connection = new ReplicationConnection($this->config, DecodeMode::GTID, $this->transport);
        try {
            $events = $connection->dump($this->uuid, $file, 4, 0, 1);
            yield from $history->trackFrom($file, 4,
                self::bounded($events, $file, $file, $limit, 4, $this->config->getTimeout()));
        } finally {
            $connection->close();
        }
    }

    /** 直接请求区间起点。消费或结构检查各自使用 BinlogHistory 验证连续性。 */
    public function range(
        Checkpoint $from, string $file, int $end, DecodeMode $mode, ?int $verifyFrom = null,
    ): Generator {
        if ($from->file === $file && $from->position === $end) {
            return;
        }
        $connection = new ReplicationConnection($this->config, $mode, $this->transport);
        try {
            $events = $connection->events($from, 0, 1);
            $range = self::bounded($events, $from->file, $file, $end, $from->position, $this->config->getTimeout());
            foreach ($range as $current => $event) {
                if ($current === $file && $event->nextPosition === $verifyFrom) {
                    // 已读至 B，下一次拉取只验证目标组，不解码目标行和 DDL。
                    $connection->mode = DecodeMode::GTID;
                }
                yield $event;
            }
        } finally {
            $connection->close();
        }
    }

    /**
     * @param iterable<Event> $events
     * @return Generator<string, Event> 键为事件所属文件，按流读取，不按文件名聚合。
     */
    public static function bounded(
        iterable $events, string $current, string $file, int $end, int $start = 4, float $timeout = 15.0,
    ): Generator {
        $lastProgress = hrtime(true);
        $read = $start;
        foreach ($events as $event) {
            if ($event->type->isHeartbeat()) {
                if (hrtime(true) - $lastProgress >= $timeout * 1_000_000_000) {
                    throw new \RuntimeException("校验 {$file}:{$end} 超时，物理事件停在 {$read}");
                }
                continue;
            }
            // 真实 ROTATE 的结束位置属于旧文件，模拟轮转不占物理位置。
            $position = $event->nextPosition;
            $leaving = $event->type === EventType::ROTATE && $event->data->file !== $file;
            if ($current === $file && ($position > $end || ($leaving && $position !== $end))) {
                throw BinlogHistory::mismatch($file, $end);
            }
            if ($position > $read) {
                $read = $position;
                $lastProgress = hrtime(true);
            }
            yield $current => $event;
            if ($current === $file && $position === $end) {
                return;
            }
            if ($event->type === EventType::ROTATE && $current !== $event->data->file) {
                $read = 4;
                $current = $event->data->file;
            }
        }
        throw new CheckpointException(CheckpointError::HISTORY_MISMATCH,
            "校验 {$file}:{$end} 前复制流提前结束，最后物理位置 {$read}");
    }
}
