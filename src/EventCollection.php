<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Buffer\EventCodec;
use EasySwoole\MysqlCdc\Buffer\EventFile;
use Generator;

/**
 * 完整事务的只读事件集合。文件缓存按块读取，批量处理请直接 foreach。
 * @implements \IteratorAggregate<int,Event>
 * @implements \ArrayAccess<int,Event>
 */
final class EventCollection implements \IteratorAggregate, \Countable, \ArrayAccess
{
    /** @internal @param list<Event>|EventFile $events */
    public function __construct(
        private readonly array|EventFile $events,
        private readonly int $count,
        private readonly BufferOptions $options = new BufferOptions(),
    ) {
    }

    /** @internal 只检查存储介质，不打开迭代器。 */
    public function isFileBacked(): bool
    {
        return $this->events instanceof EventFile;
    }

    public function count(): int
    {
        return $this->count;
    }

    public function getIterator(): Generator
    {
        if (is_array($this->events)) {
            yield from $this->events;
        } else {
            yield from $this->events->events(false);
        }
    }

    /** 按原下标倒序读取，保留原镜像。生成逆向操作使用 Transaction::toBackEvents()。 */
    public function reverse(): Generator
    {
        $i = $this->count;
        if (is_array($this->events)) {
            while ($i > 0) {
                --$i;
                yield $i => $this->events[$i];
            }
        } else {
            foreach ($this->events->events(true) as $event) {
                yield --$i => $event;
            }
        }
    }

    /** @internal */
    public function newBuffer(): EventBuffer
    {
        return new EventBuffer($this->options);
    }

    /** @internal 已溢出的准备段直接复用文件块，避免再次展开和编码。 */
    public function blocks(): Generator
    {
        if (is_array($this->events)) {
            yield from EventCodec::blocks($this->events);
        } else {
            yield from $this->events->verifiedBlocks();
        }
    }

    public function offsetExists(mixed $offset): bool
    {
        return is_int($offset) && $offset >= 0 && $offset < $this->count;
    }

    public function offsetGet(mixed $offset): Event
    {
        if ($this->offsetExists($offset)) {
            if (is_array($this->events)) {
                return $this->events[$offset];
            }
            return $this->events->at($offset, $this->count);
        }
        throw new \OutOfBoundsException('事务事件下标越界');
    }

    public function offsetSet(mixed $offset, mixed $value): void
    {
        throw new \LogicException('事务事件集合只读');
    }

    public function offsetUnset(mixed $offset): void
    {
        throw new \LogicException('事务事件集合只读');
    }
}
