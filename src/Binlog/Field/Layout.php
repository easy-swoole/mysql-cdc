<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Field;

use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\Builder\Charset;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum as Base;
use EasySwoole\MysqlCdc\Schema\Collation;
use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\SchemaException;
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
        $collations = self::collations($optional, 2, 3);
        $memberCollations = self::collations($optional, 10, 11);
        $names = isset($optional[4]) && $schema ? new Reader($optional[4]) : null;
        $enums = new Reader($optional[6] ?? '');
        $sets = new Reader($optional[5] ?? '');
        $meta = new Reader($map->metadata);
        $fields = [];
        $numeric = $character = $member = 0;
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
            // 两套排序规则按各自类别编号，ENUM/SET 的底层类型也可能是 STRING。
            if (in_array($type, [FieldType::STRING, FieldType::VARCHAR, FieldType::BLOB], true)) {
                $collation = self::collationAt($collations, $character++, $columns[$i] ?? null, $i);
                if ($collation !== null) {
                    $binary = $collation === 63;
                }
                if ($column) {
                    self::checkWidth($columns[$i], $size, $i);
                }
            } elseif ($type === FieldType::ENUM || $type === FieldType::SET) {
                self::collationAt($memberCollations, $member++, $columns[$i] ?? null, $i);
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
            || (isset($optional[3]) && count($collations) !== $character)
            || (isset($optional[11]) && count($memberCollations) !== $member)
            || (isset($optional[2]) && max(array_keys($collations)) >= $character)
            || (isset($optional[10]) && max(array_keys($memberCollations)) >= $member)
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

    /** 默认编号存于 -1，例外编号和逐列清单都从 0 开始。 */
    private static function collations(array $optional, int $default, int $list): array
    {
        $result = [];
        if (isset($optional[$default])) {
            $input = new Reader($optional[$default]);
            $result[-1] = $input->length();
            while ($input->remaining()) {
                $index = $input->length();
                $result[$index] = $input->length();
            }
        } elseif (isset($optional[$list])) {
            $input = new Reader($optional[$list]);
            while ($input->remaining()) {
                $result[] = $input->length();
            }
        }
        return $result;
    }

    private static function collationAt(array $ids, int $offset, ?Column $column, int $index): ?int
    {
        $id = $ids[$offset] ?? $ids[-1] ?? null;
        if ($column !== null && $id !== null) {
            $expected = Collation::name($column->collation ?? 'binary');
            try {
                $actual = Collation::name($id);
            } catch (SchemaException $error) {
                throw new BinlogException("列 {$index} 无法识别 TABLE_MAP 排序规则 {$id}", 0, $error);
            }
            if ($expected !== $actual) {
                throw new BinlogException("列 {$index} 的排序规则与 TABLE_MAP 不一致：{$expected} / {$actual}");
            }
        }
        return $id;
    }

    private static function checkWidth(Column $column, int $size, int $index): void
    {
        $type = $column->columnType;
        // TEXT/BLOB 记录长度前缀占用的字节数，字符串记录声明的最大字节数。
        $expected = match ($type->base) {
            Base::TINYBLOB, Base::TINYTEXT => 1,
            Base::BLOB, Base::TEXT => 2,
            Base::MEDIUMBLOB, Base::MEDIUMTEXT => 3,
            Base::LONGBLOB, Base::LONGTEXT => 4,
            default => $type->length * Charset::width($column->charset ?? 'binary'),
        };
        if ($expected !== $size) {
            throw new BinlogException("列 {$index} 的字节宽度与 TABLE_MAP 不一致：{$expected} / {$size}");
        }
    }

    /** FULL 中的成员按列字符集编码。具名行使用历史成员值，binary 保留原字节。 */
    private static function checkMembers(array $wire, array $members, ?string $charset, int $index): void
    {
        if (!Charset::isUtf8($charset) && $charset !== 'ascii' && $charset !== 'binary') {
            foreach ($wire as $i => $value) {
                $wire[$i] = Charset::decodeMember($charset, $value)
                    ?? throw new BinlogException("列 {$index} 无法转换 {$charset} 枚举成员");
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
