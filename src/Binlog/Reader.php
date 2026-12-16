<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\Mysqli\Protocol\Codec;

/** @internal 读取事件体内的小端字段。独立的子块不能越过自己的长度边界。 */
final class Reader
{
    private int $offset = 0;

    public function __construct(private readonly string $bytes)
    {
    }

    public function remaining(): int
    {
        return strlen($this->bytes) - $this->offset;
    }

    public function take(int $length): string
    {
        Codec::requireBytes($this->bytes, $this->offset, $length);
        $start = $this->offset;
        $this->offset += $length;
        return substr($this->bytes, $start, $length);
    }

    public function rest(): string
    {
        return $this->take($this->remaining());
    }

    public function uint8(): int
    {
        return Codec::int1($this->bytes, $this->offset);
    }

    public function uint16(): int
    {
        return Codec::int2($this->bytes, $this->offset);
    }

    public function uint32(): int
    {
        return Codec::int4($this->bytes, $this->offset);
    }

    public function uint48(): int
    {
        $low = $this->uint32();
        return $low | ($this->uint16() << 32);
    }

    public function uint64(): int|string
    {
        return Codec::int8($this->bytes, $this->offset);
    }

    /** 用于列数或字节数，防止列位图向上取整时溢出。 */
    public function length(): int
    {
        $length = Codec::lenencInt($this->bytes, $this->offset);
        if (!is_int($length) || $length > PHP_INT_MAX - 7) {
            throw new BinlogException('Binlog 长度编码超出事件范围');
        }
        return $length;
    }

    public function terminated(int $length): string
    {
        $name = $this->take($length);
        if ($this->uint8() !== 0) {
            throw new BinlogException('Binlog 名称缺少结束符');
        }
        return $name;
    }

    public function nullTerminated(): string
    {
        return Codec::nullTerminated($this->bytes, $this->offset);
    }
}
