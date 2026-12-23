<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Buffer;

use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventCollection;

/** @internal 单笔事务的写端。只有完整组装后才交出只读集合。 */
final class EventBuffer
{
    private array $pending = [];
    private int $bytes = 0;
    private int $count = 0;
    private ?EventFile $file = null;

    public function __construct(private readonly BufferOptions $options)
    {
    }

    public function append(Event $event): void
    {
        $last = $this->pending ? $this->pending[array_key_last($this->pending)]->source() : $this->file?->lastSource();
        $this->bytes += EventCodec::estimate($event, $last);
        $this->pending[] = $event;
        ++$this->count;
        if ($this->bytes > $this->options->bytes || ($this->file && $this->bytes >= EventCodec::BLOCK_BYTES)) {
            $this->file ??= new EventFile($this->options);
            $this->file->append($this->pending);
            $this->pending = [];
            $this->bytes = 0;
        }
    }

    /** @param list<Event> $events 已验证的 XA 块。超出内存预算时保留块边界，避免重新编码。 */
    public function appendDecodedBlock(string $block, array $events): void
    {
        $this->count += count($events);
        if ($this->file === null) {
            $last = $this->pending ? $this->pending[array_key_last($this->pending)]->source() : null;
            foreach ($events as $event) {
                $this->bytes += EventCodec::estimate($event, $last);
                if ($this->bytes > $this->options->bytes) {
                    $this->file = new EventFile($this->options);
                    if ($this->pending) {
                        $this->file->append($this->pending);
                        $this->pending = [];
                    }
                    $this->bytes = 0;
                    break;
                }
                $last = $event->source();
            }
        }
        if ($this->file !== null) {
            $this->file->appendBlock($block, $events);
        } else {
            array_push($this->pending, ...$events);
        }
    }

    public function finish(): EventCollection
    {
        if ($this->file !== null) {
            if ($this->pending) {
                $this->file->append($this->pending);
            }
            $this->file->flush();
        }
        $events = new EventCollection($this->file ?? $this->pending, $this->count, $this->options);
        $this->file = null;
        $this->pending = [];
        $this->count = $this->bytes = 0;
        return $events;
    }
}
