<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\ColumnType;
use EasySwoole\MysqlCdc\Schema\DdlDefaults;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum as Base;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\ColumnDefinition;
use EasySwoole\MysqlCdc\Schema\Statement\TypeDefinition;

/** @internal 此处才知道列继承的表排序规则。 */
final class ColumnResolver
{
    public static function resolve(ColumnDefinition $definition, string $tableCollation, DdlDefaults $defaults): Column
    {
        $type = $definition->type;
        $collation = null;
        if ($type->base->isCharacter()) {
            $collation = Charset::collation($definition->charset, $definition->collation, $tableCollation, $defaults);
            if ($definition->binary && $collation !== 'binary') {
                $collation = Charset::fromCollation($collation) . '_bin';
            }
        }
        $resolved = self::type($type, Charset::fromCollation($collation ?? 'binary'));
        if ($collation === 'binary' && !$resolved->members) {
            $resolved = self::binary($resolved);
            $collation = null;
        }
        $nullable = $definition->nullable ?? ($type->base !== Base::TIMESTAMP || $defaults->explicitDefaultsForTimestamp);
        return new Column($definition->name, $resolved, $nullable, $collation, $definition->attributes);
    }

    public static function convert(Column $column, string $collation): Column
    {
        if ($column->charset === null || $column->charset === 'binary') {
            return $column;
        }
        $type = $column->columnType;
        if ($collation === 'binary' && $type->members) {
            $members = [];
            foreach ($type->members as $text) {
                $members[] = Charset::encodeMember($column->charset, $text)
                    ?? throw new SchemaException("列 {$column->name} 无法还原 {$column->charset} 枚举成员的原始字节");
            }
            $type = new ColumnType($type->base, members: $members);
        } elseif ($collation === 'binary') {
            $type = self::binary($type);
            $collation = null;
        } elseif (Charset::width(Charset::fromCollation($collation)) > Charset::width($column->charset)) {
            $type = match ($type->base) {
                Base::TINYTEXT => new ColumnType(Base::TEXT),
                Base::TEXT => new ColumnType(Base::MEDIUMTEXT),
                Base::MEDIUMTEXT => new ColumnType(Base::LONGTEXT),
                default => $type,
            };
        }
        return new Column($column->name, $type, $column->nullable, $collation, $column->attributes);
    }

    private static function binary(ColumnType $type): ColumnType
    {
        $base = match ($type->base) {
            Base::CHAR => Base::BINARY,
            Base::VARCHAR => Base::VARBINARY,
            Base::TINYTEXT => Base::TINYBLOB,
            Base::TEXT => Base::BLOB,
            Base::MEDIUMTEXT => Base::MEDIUMBLOB,
            Base::LONGTEXT => Base::LONGBLOB,
            default => $type->base,
        };
        return new ColumnType($base, $type->length);
    }

    public static function type(TypeDefinition $definition, string $charset): ColumnType
    {
        $base = $definition->base;
        $args = $definition->arguments;
        $width = $args[0] ?? null;
        $unsigned = $definition->unsigned;
        $zerofill = $definition->zerofill;
        $scale = null;
        $members = [];
        $type = $base->value;
        if ($base === Base::ENUM || $base === Base::SET) {
            $members = self::members($definition->members, $charset);
        } elseif ($base === Base::DECIMAL) {
            $width = $width ?: 10;
            $scale = $args[1] ?? 0;
        } elseif ($base === Base::FLOAT && count($args) === 1) {
            $base = $width > 24 ? Base::DOUBLE : Base::FLOAT;
            $width = null;
        } elseif ($base->isFloatingPoint() && count($args) === 2) {
            $scale = $args[1];
        } elseif ($base->isInteger()) {
            if ($zerofill) {
                $width ??= match ($base) {
                    Base::TINYINT => 3, Base::SMALLINT => 5, Base::MEDIUMINT => 8,
                    Base::INT => 10, Base::BIGINT => 20,
                };
            } elseif ($base !== Base::TINYINT || $unsigned || $width !== 1) {
                $width = null;
            }
        } elseif (($base === Base::TEXT || $base === Base::BLOB) && $width !== null) {
            $bytes = $width * Charset::width($charset);
            $prefix = match (true) {
                $bytes <= 255 => 'tiny', $bytes <= 65535 => '', $bytes <= 16777215 => 'medium', default => 'long',
            };
            $base = Base::from($prefix . $type);
            $width = null;
        } elseif (in_array($base, [Base::CHAR, Base::BINARY, Base::BIT], true)) {
            $width ??= 1;
        } elseif ($base->hasFractionalSeconds()) {
            $width = $width ?: null;
        } elseif ($base === Base::YEAR && $width === 4) {
            $width = null;
        } elseif (in_array($base, [Base::VARCHAR, Base::VARBINARY], true)) {
            $width ??= throw new SchemaException("不支持的字段类型或参数：{$type}");
        } elseif ($width !== null) {
            throw new SchemaException("不支持的字段类型或参数：{$type}");
        }
        return new ColumnType($base, $width, $scale, $unsigned, $zerofill, $members);
    }

    /** 十六进制 ENUM/SET 成员是目标字符集中的字节，待解析完列属性再解码。 */
    private static function members(array $members, string $charset): array
    {
        $values = [];
        foreach ($members as $member) {
            $value = $member->value;
            if ($member->hexadecimal) {
                $bytes = hex2bin(strlen($value) % 2 ? '0' . $value : $value);
                if ($charset === 'binary') {
                    $value = $bytes;
                } elseif (Charset::isUtf8($charset)) {
                    // 与 MySQL 字典一致，只保留首个非法字节之前的完整字符。
                    $utf8 = '[\x00-\x7f]|[\xc2-\xdf][\x80-\xbf]'
                        . '|(?:\xe0[\xa0-\xbf]|[\xe1-\xec\xee-\xef][\x80-\xbf]|\xed[\x80-\x9f])[\x80-\xbf]';
                    if ($charset === 'utf8mb4') {
                        $utf8 .= '|(?:\xf0[\x90-\xbf]|[\xf1-\xf3][\x80-\xbf]|\xf4[\x80-\x8f])[\x80-\xbf]{2}';
                    }
                    if (!preg_match('/^(?:' . $utf8 . ')*+/', $bytes, $match)) {
                        throw new SchemaException('无法解码枚举成员');
                    }
                    $value = $match[0];
                } else {
                    $value = Charset::decodeMember($charset, $bytes)
                        ?? throw new SchemaException("无法转换枚举字符集：{$charset}");
                }
            }
            $values[] = $charset === 'binary' ? $value : rtrim($value, ' ');
        }
        return $values;
    }
}
