<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Buffer;

use EasySwoole\MysqlCdc\Binlog\Data\RowsQuery;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\TransactionBufferException;
use Generator;

/** @internal 匿名文件。首尾各存块长及续用 SQL 的来源偏移，无需建立随块数增长的索引。 */
final class EventFile
{
    private const FRAME = 16;
    private const NO_SOURCE = -1;
    // 仅判断下一块是否仍属同一语句。写端不延长已落盘 SQL 的生命周期。
    private ?\WeakReference $last = null;
    private int $origin = self::NO_SOURCE;
    private int $cachedOrigin = self::NO_SOURCE;
    private ?RowsQuery $cachedSource = null;

    /** @var resource */
    private $handle;
    private int $length = 0;
    private array $ddl = [];

    /** @var list<Event> 下标访问只保留一个块，迭代器有各自的局部位置。 */
    private array $cached = [];
    private ?EventCodec $indexDecoder = null;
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
        foreach (EventCodec::groups($events, $this->lastSource()) as $rows) {
            $this->appendBlock(EventCodec::encode($rows, $this->lastSource()), $rows);
        }
    }

    public function lastSource(): ?RowsQuery
    {
        return $this->last?->get();
    }

    /** XA 恢复已经验证并解码过块，直接保留原始载荷。 */
    public function appendBlock(string $block, array $events): void
    {
        $previous = $this->lastSource();
        $origin = $previous !== null && $previous === $events[0]->source() ? $this->origin : self::NO_SOURCE;
        $last = $events[array_key_last($events)]->source();
        if ($last !== $previous) {
            $this->last = $last === null ? null : \WeakReference::create($last);
            $this->origin = $this->length;
        }
        $frame = pack('PP', strlen($block), $origin);
        foreach ([$frame, $block, $frame] as $part) {
            if (@fwrite($this->handle, $part) !== strlen($part)) {
                throw new TransactionBufferException('事务缓存写入不完整');
            }
        }
        $this->length += strlen($block) + 2 * self::FRAME;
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

    /** 每个块直接指向包含原文的块。首尾一致才能按任一方向定位。 */
    private function frame(int $pos, bool $reverse): array
    {
        $header = $this->read($reverse ? $pos - self::FRAME : $pos, self::FRAME);
        ['size' => $size, 'origin' => $origin] = unpack('Psize/Porigin', $header);
        if ($size < 32 || $size > ($reverse ? $pos : $this->length - $pos) - 2 * self::FRAME) {
            throw new TransactionBufferException('事务缓存块长度错误');
        }
        $start = $reverse ? $pos - 2 * self::FRAME - $size : $pos;
        if ($origin < self::NO_SOURCE || $origin >= $start
            || $this->read($reverse ? $start : $start + self::FRAME + $size, self::FRAME) !== $header) {
            throw new TransactionBufferException('事务缓存块首尾或来源偏移错误');
        }
        return [$start, $origin, $this->read($start + self::FRAME, $size)];
    }

    private function blocks(bool $reverse, ?int $pos = null): Generator
    {
        $pos ??= $reverse ? $this->length : 0;
        while ($reverse ? $pos > 0 : $pos < $this->length) {
            [$start, $origin, $block] = $this->frame($pos, $reverse);
            yield $start => [$origin, $block];
            $pos = $reverse ? $start : $start + 2 * self::FRAME + strlen($block);
            unset($block);
        }
    }

    /** 准备 XA 直接复用编码块。先验证文件内容，防止把损坏块发布到正式断点。 */
    public function verifiedBlocks(): Generator
    {
        foreach ($this->blocks(false) as [, $block]) {
            try {
                EventCodec::verifiedBody($block);
            } catch (\UnexpectedValueException $error) {
                throw new TransactionBufferException('事务缓存块校验失败', 0, $error);
            }
            yield $block;
        }
    }

    /** @return list<Event> */
    private function decode(EventCodec $decoder, int $start, int $origin, string $block): array
    {
        try {
            $previous = null;
            if ($origin !== self::NO_SOURCE) {
                if ($this->cachedOrigin !== $origin) {
                    [, , $anchor] = $this->frame($origin, false);
                    $this->cachedSource = EventCodec::lastSource($anchor);
                    $this->cachedOrigin = $origin;
                    unset($anchor);
                }
                $previous = $this->cachedSource;
            }
            $events = $decoder->decode($block, $this->ddl, $previous);
            $last = $events[array_key_last($events)]->source();
            if ($last !== null && $last !== $previous) {
                $this->cachedOrigin = $start;
                $this->cachedSource = $last;
            }
            return $events;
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

        $decoder = $this->indexDecoder ??= new EventCodec();
        foreach ($this->blocks($reverse, $position) as $start => [$origin, $block]) {
            $events = $this->decode($decoder, $start, $origin, $block);
            $first = $reverse ? $cursor - count($events) : $cursor;
            if (isset($events[$index - $first])) {
                $this->first = $first;
                $this->start = $start;
                $this->end = $start + strlen($block) + 2 * self::FRAME;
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
        $decoder = new EventCodec();
        foreach ($this->blocks($reverse) as $start => [$origin, $block]) {
            $events = $this->decode($decoder, $start, $origin, $block);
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
