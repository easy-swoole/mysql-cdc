<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Gtid;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use Generator;

/** @internal 通过各文件的前序集合缩小 GTID 查找范围。 */
final class GtidProbe
{
    private ?bool $earlier = null;

    public function __construct(private readonly GtidIdentifier $gtid)
    {
    }

    public function earlier(): ?bool
    {
        return $this->earlier;
    }

    /** 文件头探测仅消费初始轮转、格式描述和紧邻的集合或首个物理事件。 */
    public function header(iterable $events): ?bool
    {
        foreach ($this->read($events, true) as $_) {
            // 初始控制事件已由历史层处理。
        }
        return $this->earlier;
    }

    /** @param iterable<Event> $events 由 BinlogHistory 验证的单文件流。 */
    public function read(iterable $events, bool $headerOnly = false): Generator
    {
        $this->earlier = null;
        $header = true;
        foreach ($events as $event) {
            if ($event->type->isHeartbeat()) {
                continue;
            }
            if ($header && $event->type !== EventType::FORMAT_DESCRIPTION && $event->type !== EventType::ROTATE) {
                $header = false;
                $this->earlier = PreviousGtids::contains($event, $this->gtid);
                if ($headerOnly || $this->earlier === true) {
                    return;
                }
            }
            yield $event;
        }
    }
}
