<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Field;

use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;

/** @internal 输出 JSON 文本，避免把大整数、DECIMAL 转为浮点数，区分 JSON null 与 SQL NULL。 */
final class BinaryJson
{
    public const ENCODE = JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR;

    public static function decode(string $bytes): string
    {
        return self::parse($bytes, false);
    }

    /** 差异更新时才保留容器树。叶子始终是精确的 JSON 文本。 */
    public static function parse(string $bytes, bool $tree = true): string|JsonContainer
    {
        $input = new Reader($bytes);
        $json = self::value($input->uint8(), $input, 0, $tree);
        if ($input->remaining()) {
            throw new BinlogException('JSON 根节点长度不匹配');
        }
        return $json;
    }

    private static function value(int $type, Reader $input, int $depth, bool $tree): string|JsonContainer
    {
        return match ($type) {
            0, 1, 2, 3 => self::container($type, $input, $depth + 1, $tree),
            4 => match ($input->uint8()) {
                0 => 'null', 1 => 'true', 2 => 'false',
                default => throw new BinlogException('JSON 字面量无效'),
            },
            5 => (string) (($input->uint16() ^ 0x8000) - 0x8000),
            6 => (string) $input->uint16(),
            7 => (string) (($input->uint32() ^ 0x80000000) - 0x80000000),
            8 => (string) $input->uint32(),
            9 => (string) unpack('P', $input->take(8))[1],
            10 => (string) $input->uint64(),
            11 => self::floatingPoint(unpack('e', $input->take(8))[1]),
            12 => json_encode($input->take(self::length($input)), self::ENCODE),
            15 => self::opaque($input),
            default => throw new BinlogException("未知二进制 JSON 类型：{$type}"),
        };
    }

    private static function floatingPoint(float $value): string
    {
        if (!is_finite($value)) {
            throw new BinlogException('JSON 浮点数必须是有限值');
        }
        // %h 固定使用小数点，精度 -1 生成可往返的表示，不读取进程的 serialize_precision。
        $number = sprintf('%.*h', -1, $value);
        return strpbrk($number, '.e') === false ? $number . '.0' : $number;
    }

    private static function length(Reader $input): int
    {
        $length = 0;
        for ($shift = 0; $shift <= 28; $shift += 7) {
            $byte = $input->uint8();
            $length |= ($byte & 127) << $shift;
            if ($byte < 128) {
                return $length;
            }
        }
        throw new BinlogException('JSON 变长整数无效');
    }

    private static function opaque(Reader $input): string
    {
        $type = $input->uint8();
        $data = new Reader($input->take(self::length($input)));
        if ($type === 246) {
            $value = Decimal::decode($data, $data->uint8(), $data->uint8());
        } elseif (in_array($type, [7, 10, 11, 12], true)) {
            $value = json_encode(Temporal::json(unpack('P', $data->take(8))[1], $type), self::ENCODE);
        } else {
            $value = json_encode("base64:type{$type}:" . base64_encode($data->rest()), self::ENCODE);
        }
        if ($data->remaining()) {
            throw new BinlogException('JSON 扩展值长度无效');
        }
        return $value;
    }

    private static function container(int $type, Reader $input, int $depth, bool $tree): string|JsonContainer
    {
        if ($depth > 100) {
            throw new BinlogException('JSON 嵌套超过 100 层');
        }
        $object = $type < 2;
        $width = ($type & 1) ? 4 : 2;
        $count = $input->unsigned($width);
        $size = $input->unsigned($width);
        $header = 2 * $width + $count * ($width + 1 + ($object ? $width + 2 : 0));
        if ($size < $header) {
            throw new BinlogException('JSON 容器长度无效');
        }
        // 偏移相对容器起始处，包含已经读取的两个整数。对当前容器单独限界。
        $offset = 2 * $width;
        $bytes = $input->take($size - $offset);
        $keys = new Reader($bytes);
        $entries = new Reader($bytes, $object ? $count * ($width + 2) : 0);
        $values = [];
        $ranges = [];
        for ($i = 0; $i < $count; ++$i) {
            $key = '';
            if ($object) {
                $start = $keys->unsigned($width);
                $length = $keys->uint16();
                if ($start < $header || $start + $length > $size) {
                    throw new BinlogException('JSON 键偏移越界');
                }
                $key = substr($bytes, $start - $offset, $length);
            }
            $tag = $entries->uint8();
            // 字面量、16 位数及大容器内的 32 位数直接存放于偏移槽。
            if (in_array($tag, [4, 5, 6], true) || ($width === 4 && ($tag === 7 || $tag === 8))) {
                $value = self::value($tag, new Reader($entries->take($width)), $depth, $tree);
            } else {
                $start = $entries->unsigned($width);
                if ($start < $header || $start >= $size || isset($ranges[$start])) {
                    throw new BinlogException('JSON 值偏移无效');
                }
                $reader = new Reader($bytes, $start - $offset);
                $value = self::value($tag, $reader, $depth, $tree);
                $ranges[$start] = $reader->position() + $offset;
            }
            if ($tree) {
                $values[$object ? $key : $i] = $value;
            } else {
                $values[] = $object ? json_encode($key, self::ENCODE) . ':' . $value : $value;
            }
        }
        // 原地更新可能改变值的物理顺序，各值仍须互不重叠。
        ksort($ranges);
        $end = $header;
        foreach ($ranges as $start => $limit) {
            if ($start < $end) {
                throw new BinlogException('JSON 值发生重叠');
            }
            $end = $limit;
        }
        if ($tree) {
            return new JsonContainer($object, $values);
        }
        return ($object ? '{' : '[') . implode(',', $values) . ($object ? '}' : ']');
    }
}
