<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Field;

use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum as Base;
use EasySwoole\MysqlCdc\Schema\Table;

/** @internal 按物理列序号展开 TABLE_MAP。可选字段的下标只统计对应类别的列。 */
final class Layout
{
    /** @return list<Field> */
    public static function parse(TableMap $map, ?Table $schema): array
    {
        $columns = $schema?->columns();
        if ($columns !== null && count($columns) !== $map->columnCount) {
            throw new BinlogException('表结构和 TABLE_MAP 列数不一致');
        }
        $optional = self::optional($map->optionalMetadata);
        $signs = $optional[1] ?? null;
        $collations = self::collations($optional);
        $names = isset($optional[4]) && $schema ? new Reader($optional[4]) : null;
        $enums = new Reader($optional[6] ?? '');
        $sets = new Reader($optional[5] ?? '');
        $meta = new Reader($map->metadata);
        $fields = [];
        $numeric = $character = 0;
        for ($i = 0; $i < $map->columnCount; ++$i) {
            $code = ord($map->columnTypes[$i]);
            $type = FieldType::tryFrom($code) ?? throw new BinlogException("列 {$i} 不支持的类型码：{$code}");
            [$type, $size, $scale] = self::definition($type, $meta);
            $column = $columns[$i]->columnType ?? null;
            if ($names && $names->take($names->length()) !== $columns[$i]->name) {
                throw new BinlogException("列 {$i} 的名称与 TABLE_MAP 不一致");
            }
            if ($column && !self::matches($type, $column->base)) {
                throw new BinlogException("列 {$i} 的表结构类型与 TABLE_MAP 不一致");
            }
            if ($column && (($column->fsp !== null && $column->fsp !== $scale)
                || ($type === FieldType::NEWDECIMAL && [$size, $scale] !== [$column->precision, $column->scale])
                || ($type === FieldType::BIT && $column->length !== $size))) {
                throw new BinlogException("列 {$i} 的精度与 TABLE_MAP 不一致");
            }
            $unsigned = $column?->unsigned;
            $binary = $column?->base === Base::BINARY;
            $members = $column?->members ?? [];
            if ($type->hasSignedness() && $signs !== null) {
                // SIGNEDNESS 的列顺序从最高位开始，包含 YEAR、浮点数和 DECIMAL。
                $byte = $signs[intdiv($numeric, 8)] ?? throw new BinlogException('SIGNEDNESS 位图截断');
                $flag = (bool) (ord($byte) & (0x80 >> ($numeric++ % 8)));
                if ($column?->isInteger() && $unsigned !== $flag) {
                    throw new BinlogException("列 {$i} 的整数符号与 TABLE_MAP 不一致");
                }
                $unsigned = $flag;
            }
            if (in_array($type, [FieldType::STRING, FieldType::VARCHAR, FieldType::BLOB], true)) {
                $collation = $collations[$character++] ?? $collations[-1] ?? null;
                if ($collation !== null) {
                    if ($column && $type === FieldType::STRING && $binary !== ($collation === 63)) {
                        throw new BinlogException("列 {$i} 的二进制属性与 TABLE_MAP 不一致");
                    }
                    $binary = $collation === 63;
                }
            }
            if (($type === FieldType::ENUM && isset($optional[6]))
                || ($type === FieldType::SET && isset($optional[5]))) {
                $wire = self::members($type === FieldType::ENUM ? $enums : $sets);
                if ($column === null) {
                    $members = $wire;
                } else {
                    self::checkMembers($wire, $members, $columns[$i]->charset, $i);
                }
            }
            $fields[] = new Field($type, $size, $scale, $unsigned, $binary, $members);
        }
        if ($meta->remaining() || $enums->remaining() || $sets->remaining() || $names?->remaining()
            || ($signs !== null && strlen($signs) !== intdiv($numeric + 7, 8))) {
            throw new BinlogException('TABLE_MAP 元数据与列清单不匹配');
        }
        return $fields;
    }

    /** @return array{FieldType,int,int} 类型、字节宽度或精度、小数位数 */
    private static function definition(FieldType $type, Reader $meta): array
    {
        if ($type === FieldType::BIT) {
            $bits = $meta->uint8();
            $bytes = $meta->uint8();
            $width = $bits + 8 * $bytes;
            if ($bits > 7 || $width < 1 || $width > 64) {
                throw new BinlogException('无效的 BIT 元数据');
            }
            return [$type, $width, 0];
        }
        $scale = 0;
        $size = match ($type) {
            FieldType::TINY, FieldType::YEAR => 1,
            FieldType::SHORT => 2,
            FieldType::INT24, FieldType::DATE => 3,
            FieldType::LONG => 4,
            FieldType::LONGLONG => 8,
            FieldType::VARCHAR => $meta->uint16(),
            FieldType::STRING, FieldType::ENUM, FieldType::SET => self::stringMetadata($meta, $type),
            FieldType::DATETIME2, FieldType::TIME2, FieldType::TIMESTAMP2 => 0,
            default => $meta->uint8(),
        };
        if (in_array($type, [FieldType::DATETIME2, FieldType::TIME2, FieldType::TIMESTAMP2, FieldType::NEWDECIMAL], true)) {
            $scale = $meta->uint8();
        }
        $valid = match ($type) {
            FieldType::SET => in_array($size, [1, 2, 3, 4, 8], true),
            FieldType::ENUM => $size === 1 || $size === 2,
            FieldType::BLOB, FieldType::JSON, FieldType::GEOMETRY => $size >= 1 && $size <= 4,
            FieldType::FLOAT => $size === 4,
            FieldType::DOUBLE => $size === 8,
            FieldType::NEWDECIMAL => $size >= 1 && $size <= 65 && $scale <= min($size, 30),
            FieldType::DATETIME2, FieldType::TIME2, FieldType::TIMESTAMP2 => $scale <= 6,
            default => true,
        };
        if (!$valid) {
            throw new BinlogException("无效的 {$type->name} 元数据");
        }
        return [$type, $size, $scale];
    }

    private static function stringMetadata(Reader $meta, FieldType &$type): int
    {
        $kind = $meta->uint8();
        $size = $meta->uint8();
        if ($kind === FieldType::ENUM->value || $kind === FieldType::SET->value) {
            $type = FieldType::from($kind);
            return $size;
        }
        if (($kind | 0x30) !== FieldType::STRING->value) {
            throw new BinlogException('未知的 STRING 子类型');
        }
        // 元数据首字节的第 4、5 位编码了长 CHAR 的高两位长度。
        return $size | ((($kind & 0x30) ^ 0x30) << 4);
    }

    private static function optional(string $bytes): array
    {
        $input = new Reader($bytes);
        $fields = [];
        while ($input->remaining()) {
            $code = $input->uint8();
            $fields[$code] = $input->take($input->length());
        }
        return $fields;
    }

    private static function collations(array $optional): array
    {
        $result = [];
        if (isset($optional[2])) {
            $input = new Reader($optional[2]);
            $result[-1] = $input->length();
            while ($input->remaining()) {
                $index = $input->length();
                $result[$index] = $input->length();
            }
        } elseif (isset($optional[3])) {
            $input = new Reader($optional[3]);
            while ($input->remaining()) {
                $result[] = $input->length();
            }
        }
        return $result;
    }

    /** FULL 中的成员按列字符集编码。具名行始终使用历史结构中的 UTF-8 名称。 */
    private static function checkMembers(array $wire, array $members, ?string $charset, int $index): void
    {
        if (!in_array($charset, ['utf8mb4', 'utf8mb3', 'ascii', 'binary'], true)) {
            $encoding = $charset === 'latin1' ? 'Windows-1252' : $charset;
            foreach ($wire as $i => $value) {
                if (!$encoding || !function_exists('iconv')
                    || ($wire[$i] = @iconv($encoding, 'UTF-8', $value)) === false) {
                    throw new BinlogException("列 {$index} 无法转换 {$charset} 枚举成员");
                }
            }
        }
        if ($wire !== $members) {
            throw new BinlogException("列 {$index} 的 ENUM/SET 成员与 TABLE_MAP 不一致");
        }
    }

    private static function members(Reader $input): array
    {
        $values = [];
        for ($n = $input->length(); $n > 0; --$n) {
            $values[] = $input->take($input->length());
        }
        return $values;
    }

    private static function matches(FieldType $type, Base $base): bool
    {
        return match ($type) {
            FieldType::TINY => $base === Base::TINYINT,
            FieldType::SHORT => $base === Base::SMALLINT,
            FieldType::INT24 => $base === Base::MEDIUMINT,
            FieldType::LONG => $base === Base::INT,
            FieldType::LONGLONG => $base === Base::BIGINT,
            FieldType::NEWDECIMAL => $base === Base::DECIMAL,
            FieldType::DATETIME2 => $base === Base::DATETIME,
            FieldType::TIMESTAMP2 => $base === Base::TIMESTAMP,
            FieldType::TIME2 => $base === Base::TIME,
            FieldType::STRING => $base === Base::CHAR || $base === Base::BINARY,
            FieldType::VARCHAR => $base === Base::VARCHAR || $base === Base::VARBINARY,
            FieldType::BLOB => $base->isBlobOrText(),
            FieldType::GEOMETRY => $base->isSpatial(),
            default => $type->name === $base->name,
        };
    }
}
