<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\DecimalStorage;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum as Base;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\Index;
use EasySwoole\MysqlCdc\Schema\IndexPart;
use EasySwoole\MysqlCdc\Schema\IdentifierCase;
use EasySwoole\MysqlCdc\Schema\SchemaException;

/** @internal 按最终列映射重建索引成员和前缀。 */
final class IndexBinder
{
    /**
     * 旧索引按原列身份绑定，新索引只引用最终列名。删除最后一个成员会移除索引。
     * @param array<string,Column|null> $targets 列名对应的最终列，null 表示删除
     * @param array<string,Column> $replaced 被同名新增列接管的旧列
     */
    public static function bind(Index $index, array $targets, array $replaced = []): ?Index
    {
        $members = [];
        foreach ($index->parts as $part) {
            $name = $part->column;
            if ($name === null) {
                $members[] = $part;
                continue;
            }
            $key = IdentifierCase::lower($name);
            if (!array_key_exists($key, $targets)) {
                throw new SchemaException("字段不存在：{$name}");
            }
            $column = $targets[$key];
            if ($column === null) {
                continue;
            }
            $length = self::prefixLength($index->kind, $column, $part->prefixLength, $replaced[$key] ?? null);
            $members[] = $length === $part->prefixLength && $column->name === $name
                ? $part : new IndexPart($column->name, $length, $part->descending);
        }
        return $members ? new Index(
            $index->unique, $members, $index->kind, $index->name, $index->implicit, $index->explicitAlgorithm,
        ) : null;
    }

    private static function prefixLength(IndexType $kind, Column $column, ?int $length, ?Column $replaced): ?int
    {
        $base = $column->columnType->base;
        if ($kind === IndexType::FULLTEXT) {
            return null;
        }
        if ($base->isSpatial()) {
            // SPATIAL 和 USING RTREE 在算法解析完成后统一映射到字典中的空间键长度。
            return $kind === IndexType::SPATIAL ? 32 : $length;
        }
        $bounded = $base->isStringWithLength();
        if (!$bounded && !$base->isBlobOrText()) {
            return null;
        }
        if ($length === null && $replaced !== null) {
            $length = self::keyLength($replaced);
        }
        // 已覆盖完整定长或变长字段的前缀不再单独记录。
        return $bounded && $length !== null && $length >= $column->columnType->length ? null : $length;
    }

    /** 同名新增列接管旧索引时，MySQL 沿用原字段的键长度。 */
    public static function keyLength(Column $column): ?int
    {
        $type = $column->columnType;
        if ($type->base->isStringWithLength()) {
            return $type->length;
        }
        $fraction = intdiv(($type->fsp ?? 0) + 1, 2);
        return match ($type->base) {
            Base::TINYINT, Base::YEAR => 1,
            Base::SMALLINT => 2,
            Base::MEDIUMINT, Base::DATE => 3,
            Base::INT, Base::FLOAT => 4,
            Base::DOUBLE, Base::BIGINT => 8,
            Base::BIT => intdiv($type->length + 7, 8),
            Base::TIME => 3 + $fraction,
            Base::TIMESTAMP => 4 + $fraction,
            Base::DATETIME => 5 + $fraction,
            Base::ENUM, Base::SET => self::memberKeyLength($column),
            Base::DECIMAL => DecimalStorage::bytes($type->length, $type->scale),
            default => throw new SchemaException("无法推导原字段 {$column->name} 的索引长度"),
        };
    }

    private static function memberKeyLength(Column $column): ?int
    {
        $count = count($column->columnType->members);
        $bytes = $column->columnType->base === Base::ENUM
            ? ($count > 255 ? 2 : 1)
            : ($count > 32 ? 8 : intdiv($count + 7, 8));
        // 旧索引长度按原字符集折算为字符数，不足一个字符时不限制新列前缀。
        return intdiv($bytes, Charset::width($column->charset)) ?: null;
    }
}
