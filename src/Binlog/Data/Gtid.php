<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\Binlog\EventData;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\Mysqli\Exception\ProtocolException;

final class Gtid implements EventData
{
    private function __construct(
        public readonly int $flags,
        public readonly string $sid,
        public readonly int $gno,
        public readonly int|string|null $lastCommitted,
        public readonly int|string|null $sequenceNumber,
        /** 提交时间、事务长度等后续扩展原样保留。 */
        public readonly string $extension,
        public readonly ?string $tag = null,
        private readonly ?int $taggedLength = null,
    ) {
    }

    public function identifier(): string
    {
        $tag = $this->tag === null ? '' : $this->tag . ':';
        return "{$this->sid}:{$tag}{$this->gno}";
    }

    /** 定位只使用源端声明的完整事务长度，不按第一条 QUERY 推测结束位置。 */
    public function transactionLength(): ?int
    {
        if ($this->tag !== null) {
            return $this->taggedLength;
        }
        if (strlen($this->extension) < 8) {
            return null;
        }
        $offset = (ord($this->extension[6]) & 0x80) ? 14 : 7;
        if (strlen($this->extension) <= $offset) {
            return null;
        }
        try {
            return (new Reader(substr($this->extension, $offset)))->length();
        } catch (ProtocolException $error) {
            throw new BinlogException('GTID 事务长度编码损坏', 0, $error);
        }
    }

    public static function decode(Reader $body, bool $anonymous): self
    {
        $flags = $body->uint8();
        $sid = self::sid($body->take(16));
        $gno = $body->uint64();
        if (!is_int($gno) || $gno === PHP_INT_MAX || ($anonymous ? $gno !== 0 : $gno < 1)) {
            throw new BinlogException('GTID 事务编号无效');
        }
        $last = $sequence = null;
        if ($body->remaining()) {
            if ($body->uint8() !== 2) {
                throw new BinlogException('不支持的 GTID 逻辑时钟格式');
            }
            $last = $body->uint64();
            $sequence = $body->uint64();
        }
        return new self($flags, $sid, $gno, $last, $sequence, $body->rest());
    }

    private static function sid(string $uuid): string
    {
        $hex = bin2hex($uuid);
        return implode('-', [substr($hex, 0, 8), substr($hex, 8, 4), substr($hex, 12, 4),
            substr($hex, 16, 4), substr($hex, 20)]);
    }

    /** GTID_TAGGED 使用 MySQL serialization，UUID 的每个字节也按变长整数编码。 */
    public static function tagged(Reader $body): self
    {
        $length = $body->remaining();
        if (self::number($body) !== 1 || self::number($body) !== $length || self::number($body) > 12) {
            throw new BinlogException('不支持的带标签 GTID 版本、长度或必需字段');
        }
        self::field($body, 0);
        $flags = self::number($body);
        self::field($body, 1);
        $uuid = '';
        for ($i = 0; $i < 16; ++$i) {
            $byte = self::number($body);
            if ($byte > 255) {
                throw new BinlogException('GTID UUID 字节越界');
            }
            $uuid .= chr($byte);
        }
        self::field($body, 2);
        $gno = self::number($body, true);
        self::field($body, 3);
        $tag = $body->take(self::number($body));
        if ($flags > 255 || $gno < 1 || $gno === PHP_INT_MAX || !preg_match('/^[a-zA-Z_][a-zA-Z0-9_]{0,31}$/D', $tag)) {
            throw new BinlogException('带标签 GTID 标志、编号或标签无效');
        }
        self::field($body, 4);
        $last = self::number($body, true);
        self::field($body, 5);
        $sequence = self::number($body, true);

        // 6、8、9 为提交时间、事务长度和源版本。其他字段可选，保留原始扩展。
        $extension = $body->rest();
        $tail = new Reader($extension);
        $previous = 5;
        $transactionLength = null;
        $required = [6 => true, 8 => true, 9 => true];
        while ($tail->remaining()) {
            $id = self::number($tail);
            if ($id <= $previous) {
                throw new BinlogException('GTID 扩展字段顺序错误');
            }
            if ($id > 11) {
                break;
            }
            $value = self::number($tail);
            if ($id === 8) {
                $transactionLength = $value;
            }
            unset($required[$id]);
            $previous = $id;
        }
        if ($required) {
            throw new BinlogException('GTID 缺少必要的扩展字段');
        }
        return new self($flags, self::sid($uuid), $gno, $last, $sequence, $extension, strtolower($tag), $transactionLength);
    }

    private static function field(Reader $reader, int $id): void
    {
        if (self::number($reader) !== $id) {
            throw new BinlogException("GTID 缺少字段 {$id}");
        }
    }

    /** 首字节末尾连续的 1 表示额外字节数。九字节形式保留完整 64 位，带符号数使用 ZigZag。 */
    private static function number(Reader $reader, bool $signed = false): int
    {
        $first = $reader->uint8();
        $extra = 0;
        while ($first & (1 << $extra)) {
            ++$extra;
        }
        $value = $first >> ($extra + 1);
        $shift = max(0, 7 - $extra);
        for ($i = 0; $i < $extra; ++$i) {
            $value |= $reader->uint8() << ($shift + 8 * $i);
        }
        if ($signed) {
            return (($value >> 1) & PHP_INT_MAX) ^ -($value & 1);
        }
        if ($value < 0) {
            throw new BinlogException('GTID 变长整数越界');
        }
        return $value;
    }
}
