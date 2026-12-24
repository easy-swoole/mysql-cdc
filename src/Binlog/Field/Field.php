<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Field;

use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\Mysqli\Protocol\Codec;

/** @internal 单列在行镜像中的编码，由同一个 TABLE_MAP 下的所有行复用。 */
final class Field
{
    /** @param list<string> $members */
    public function __construct(
        public readonly FieldType $type,
        private readonly int $size,
        private readonly int $scale,
        private readonly ?bool $unsigned,
        private readonly bool $binary,
        private readonly array $members,
    ) {
    }

    /** 成员的空字符串可能对应不同序号，原值随展示值交给行解码器。 */
    public function read(Reader $input, int|string|null &$member = null): int|float|string
    {
        $member = null;
        return match ($this->type) {
            FieldType::TINY, FieldType::SHORT, FieldType::INT24, FieldType::LONG, FieldType::LONGLONG
                => $this->integer($input),
            FieldType::FLOAT => unpack('g', $input->take(4))[1],
            FieldType::DOUBLE => unpack('e', $input->take(8))[1],
            FieldType::NEWDECIMAL => Decimal::decode($input, $this->size, $this->scale),
            FieldType::YEAR => ($year = $input->uint8()) ? $year + 1900 : 0,
            FieldType::DATE => Temporal::date($input),
            FieldType::TIME2, FieldType::DATETIME2, FieldType::TIMESTAMP2
                => Temporal::decode($input, $this->type, $this->scale),
            FieldType::STRING, FieldType::VARCHAR => $this->string($input),
            FieldType::BIT => self::mask(strrev($input->take(intdiv($this->size + 7, 8)))),
            FieldType::ENUM => $this->enum($member = $input->unsigned($this->size)),
            FieldType::SET => $this->set($input->take($this->size), $member),
            FieldType::BLOB, FieldType::GEOMETRY => $input->take($input->unsigned($this->size)),
            FieldType::JSON => BinaryJson::decode($this->jsonBytes($input)),
        };
    }

    /** 保留旧文档的读取位置，差异位图在旧镜像之后才出现。 */
    public function deferJson(Reader $input): Reader
    {
        $start = clone $input;
        $input->skip($input->unsigned($this->size));
        return $start;
    }

    public function jsonBytes(Reader $input): string
    {
        return $input->take($input->unsigned($this->size));
    }

    private function integer(Reader $input): int|string
    {
        if ($this->unsigned === null) {
            throw new BinlogException('缺少整数符号信息，请提供对应位点的表结构');
        }
        if ($this->size === 8) {
            return $this->unsigned ? $input->uint64() : unpack('P', $input->take(8))[1];
        }
        $value = $input->unsigned($this->size);
        $sign = 1 << ($this->size * 8 - 1);
        return !$this->unsigned && $value >= $sign ? $value - 2 * $sign : $value;
    }

    private function string(Reader $input): string
    {
        $length = $input->unsigned($this->size > 255 ? 2 : 1);
        if ($length > $this->size) {
            throw new BinlogException('字符串长度超过 TABLE_MAP 声明的字节数');
        }
        $value = $input->take($length);
        // MySQL 写入 STRING 前会移除填充字节。只有定长 BINARY 需要补回末尾的零。
        return $this->type === FieldType::STRING && $this->binary ? str_pad($value, $this->size, "\0") : $value;
    }

    private static function mask(string $littleEndian): int|string
    {
        $offset = 0;
        return Codec::int8(str_pad($littleEndian, 8, "\0"), $offset);
    }

    private function enum(int $index): int|string
    {
        if (!$this->members) {
            return $index;
        }
        return $index === 0 ? '' : ($this->members[$index - 1] ?? throw new BinlogException('ENUM 编号越界'));
    }

    private function set(string $bytes, int|string|null &$member): int|string
    {
        $member = self::mask($bytes);
        if (!$this->members) {
            return $member;
        }
        $selected = [];
        for ($i = 0; $i < $this->size * 8; ++$i) {
            if (ord($bytes[intdiv($i, 8)]) & (1 << ($i % 8))) {
                $selected[] = $this->members[$i] ?? throw new BinlogException('SET 成员位越界');
            }
        }
        return implode(',', $selected);
    }
}
