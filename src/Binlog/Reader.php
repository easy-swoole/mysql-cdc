<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\Mysqli\Protocol\Codec;

/** @internal 按指定字节序读取事件字段。独立的子块不能越过自己的长度边界。 */
final class Reader
{
    public function __construct(private readonly string $bytes, private int $offset = 0)
    {
    }

    public function position(): int
    {
        return $this->offset;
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

    /** 延后解码时只移动游标，不复制字段内容。 */
    public function skip(int $length): void
    {
        Codec::requireBytes($this->bytes, $this->offset, $length);
        $this->offset += $length;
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

    public function uint24(): int
    {
        return Codec::int3($this->bytes, $this->offset);
    }

    /** 长度前缀和枚举成员编号均使用小端整数。 */
    public function unsigned(int $bytes): int
    {
        return match ($bytes) {
            1 => $this->uint8(),
            2 => $this->uint16(),
            3 => $this->uint24(),
            4 => $this->uint32(),
            default => throw new BinlogException("不支持的长度前缀：{$bytes}"),
        };
    }

    /** DECIMAL 数字段和时间字段使用大端编码。 */
    public function bigEndian(int $bytes): int
    {
        $data = $this->take($bytes);
        $value = 0;
        for ($i = 0; $i < $bytes; ++$i) {
            $value = ($value << 8) | ord($data[$i]);
        }
        return $value;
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

    public function uint56(): int
    {
        $low = $this->uint48();
        return $low | ($this->uint8() << 48);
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
