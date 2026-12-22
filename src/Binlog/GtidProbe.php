<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Checkpoint;
use Generator;

/** @internal 一次定位共用原断点验证结果，各文件单独判断前序集合。 */
final class GtidProbe
{
    private ?bool $earlier = null;
    private bool $verified = false;

    public function __construct(private readonly GtidIdentifier $gtid, private readonly ?Checkpoint $from)
    {
    }

    public function earlier(): ?bool
    {
        return $this->earlier;
    }

    /** 文件头探测仅消费初始轮转、格式描述和紧邻的集合或首个物理事件。 */
    public function header(iterable $events, BinlogHistory $history): ?bool
    {
        foreach ($this->read($events, $history, true) as $_) {
            // 初始控制事件已由历史层处理。
        }
        return $this->earlier;
    }

    public function verified(): bool
    {
        return $this->verified;
    }

    /** @param iterable<Event> $events 由 BinlogHistory 验证的单文件流。 */
    public function read(iterable $events, BinlogHistory $history, bool $headerOnly = false): Generator
    {
        $this->earlier = null;
        $header = true;
        foreach ($events as $event) {
            if ($event->type->isHeartbeat()) {
                continue;
            }
            if (!$this->verified && $this->from !== null && $history->file === $this->from->file) {
                $at = $this->from->position;
                $anchor = $at === 4 && $event->type === EventType::FORMAT_DESCRIPTION;
                if ($anchor || $event->nextPosition >= $at) {
                    if ((!$anchor && $event->nextPosition !== $at) || $history->digest !== $this->from->historyDigest) {
                        throw BinlogHistory::mismatch($history->file, $at);
                    }
                    $this->verified = true;
                }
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
