<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Buffer;

use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\TransactionBufferException;
use Generator;

/** @internal 匿名文件。首尾各存八字节长度，前后遍历都只需保留一个块。 */
final class EventFile
{
    /** @var resource */
    private $handle;
    private int $length = 0;
    private array $ddl = [];

    /** @var list<Event> 下标访问只保留一个块，迭代器有各自的局部位置。 */
    private array $cached = [];
    private int $first = 0;
    private int $start = 0;
    private int $end = 0;

    public function __construct(BufferOptions $options)
    {
        $this->handle = $options->open();
    }

    /** @param list<Event> $events */
    public function append(array $events): void
    {
        foreach ($events as $event) {
            if ($event->getType() === EventType::DDL) {
                $this->ddl[spl_object_id($event)] = $event;
            }
        }
        foreach (EventCodec::blocks($events) as $block) {
            $this->appendBlock($block);
        }
    }

    /** XA 恢复已经验证并解码过块，直接保留原始载荷。 */
    public function appendBlock(string $block): void
    {
        $size = pack('P', strlen($block));
        foreach ([$size, $block, $size] as $part) {
            if (@fwrite($this->handle, $part) !== strlen($part)) {
                throw new TransactionBufferException('事务缓存写入不完整');
            }
        }
        $this->length += strlen($block) + 16;
    }

    public function flush(): void
    {
        if (!@fflush($this->handle)) {
            throw new TransactionBufferException('事务缓存刷新失败');
        }
    }

    private function read(int $offset, int $size): string
    {
        if (@fseek($this->handle, $offset) !== 0) {
            throw new TransactionBufferException('事务缓存定位失败');
        }
        $bytes = @fread($this->handle, $size);
        if ($bytes === false || strlen($bytes) !== $size) {
            throw new TransactionBufferException('事务缓存读取不完整');
        }
        return $bytes;
    }

    /** 每次按局部偏移定位，支持交错遍历同一集合。 */
    private function blocks(bool $reverse, ?int $pos = null): Generator
    {
        $pos ??= $reverse ? $this->length : 0;
        while ($reverse ? $pos > 0 : $pos < $this->length) {
            $header = $this->read($reverse ? $pos - 8 : $pos, 8);
            $size = unpack('P', $header)[1];
            if ($size < 32 || $size > ($reverse ? $pos : $this->length - $pos) - 16) {
                throw new TransactionBufferException('事务缓存块长度错误');
            }
            $start = $reverse ? $pos - 16 - $size : $pos;
            if ($this->read($reverse ? $start : $start + 8 + $size, 8) !== $header) {
                throw new TransactionBufferException('事务缓存块首尾长度不一致');
            }
            yield $start => $this->read($start + 8, $size);
            $pos = $reverse ? $start : $start + 16 + $size;
        }
    }

    /** 准备 XA 直接复用编码块。先验证文件内容，防止把损坏块发布到正式断点。 */
    public function verifiedBlocks(): Generator
    {
        foreach ($this->blocks(false) as $block) {
            try {
                EventCodec::verifiedBody($block);
            } catch (\UnexpectedValueException $error) {
                throw new TransactionBufferException('事务缓存块校验失败', 0, $error);
            }
            yield $block;
        }
    }

    /** @return list<Event> */
    private function decode(string $block): array
    {
        try {
            return EventCodec::decode($block, $this->ddl);
        } catch (\Throwable $error) {
            throw new TransactionBufferException('事务缓存解码失败', 0, $error);
        }
    }

    /** 集合已检查下标。以最近块为界，从目标所在区间较近的一端开始读。 */
    public function at(int $index, int $count): Event
    {
        $offset = $index - $this->first;
        if (isset($this->cached[$offset])) {
            return $this->cached[$offset];
        }

        if ($offset < 0) {
            $reverse = $this->first - 1 - $index <= $index;
            $cursor = $reverse ? $this->first : 0;
            $position = $reverse ? $this->start : 0;
        } else {
            $after = $this->first + count($this->cached);
            $reverse = $count - 1 - $index < $index - $after;
            $cursor = $reverse ? $count : $after;
            $position = $reverse ? $this->length : $this->end;
        }

        foreach ($this->blocks($reverse, $position) as $start => $block) {
            $events = $this->decode($block);
            $first = $reverse ? $cursor - count($events) : $cursor;
            if (isset($events[$index - $first])) {
                $this->first = $first;
                $this->start = $start;
                $this->end = $start + strlen($block) + 16;
                $this->cached = $events;
                return $events[$index - $first];
            }
            $cursor = $reverse ? $first : $first + count($events);
            unset($events);
        }
        throw new TransactionBufferException('事务缓存事件数量不一致');
    }

    public function events(bool $reverse): Generator
    {
        foreach ($this->blocks($reverse) as $block) {
            $events = $this->decode($block);
            if ($reverse) {
                for ($i = count($events) - 1; $i >= 0; --$i) {
                    yield $events[$i];
                }
            } else {
                foreach ($events as $event) {
                    yield $event;
                }
            }
            unset($events);
        }
    }
}
