<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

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
    private function blocks(bool $reverse): Generator
    {
        $pos = $reverse ? $this->length : 0;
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
            yield $this->read($start + 8, $size);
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

    public function events(bool $reverse): Generator
    {
        foreach ($this->blocks($reverse) as $block) {
            try {
                $events = EventCodec::decode($block, $this->ddl);
            } catch (\Throwable $error) {
                throw new TransactionBufferException('事务缓存解码失败', 0, $error);
            }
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
