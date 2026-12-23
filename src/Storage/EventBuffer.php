<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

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
        $last = $this->pending ? $this->pending[array_key_last($this->pending)]->getSql() : null;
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
