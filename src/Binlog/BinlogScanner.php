<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use Generator;

/** @internal 只读有限区间。正常 EOF 必须发生在终点之后，连接异常原样传播。 */
final class BinlogScanner
{
    private readonly Config $config;

    public function __construct(Config $config, private readonly string $uuid)
    {
        $this->config = clone $config;
        $this->config->setDatabase('');
    }

    public function verify(Checkpoint $from): void
    {
        $digest = (new ReplicationConnection($this->config))->inspect(
            $this->uuid, $from->file, $from->position, $from->position
        );
        if ($digest !== $from->historyDigest) {
            throw BinlogHistory::mismatch($from->file, $from->position);
        }
    }

    /** 从文件头定位。位置 4 的初始摘要已包含格式描述。 */
    public function file(string $file, int $limit, BinlogHistory $history): Generator
    {
        $connection = new ReplicationConnection($this->config, DecodeMode::GTID);
        try {
            [$digest, $events] = $connection->open($this->uuid, $file, 4, 0, 1);
            yield from $history->trackFrom($file, 4, $digest, self::bounded($events, $file, $file, $limit));
        } finally {
            $connection->close();
        }
    }

    /** 从已校验前缀续读，交给消费或结构检查各自的 BinlogHistory，避免重复计算摘要。 */
    public function range(
        Checkpoint $from, string $file, int $end, DecodeMode $mode, ?int $verifyFrom = null,
    ): Generator {
        if ($from->file === $file && $from->position === $end) {
            return;
        }
        $connection = new ReplicationConnection($this->config, $mode);
        try {
            $events = $connection->events($from, 0);
            foreach (self::bounded($events, $from->file, $file, $end) as $current => $event) {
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
    public static function bounded(iterable $events, string $current, string $file, int $end): Generator
    {
        foreach ($events as $event) {
            if ($event->type->isHeartbeat()) {
                continue;
            }
            // 真实 ROTATE 的结束位置属于旧文件，模拟轮转不占物理位置。
            $position = $event->nextPosition;
            $leaving = $event->type === EventType::ROTATE && $event->data->file !== $file;
            if ($current === $file && ($position > $end || ($leaving && $position !== $end))) {
                throw BinlogHistory::mismatch($file, $end);
            }
            yield $current => $event;
            if ($current === $file && $position === $end) {
                return;
            }
            if ($event->type === EventType::ROTATE) {
                $current = $event->data->file;
            }
        }
        throw BinlogHistory::mismatch($file, $end);
    }
}
