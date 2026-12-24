<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\DecimalStorage;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum as Base;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType as Op;
use EasySwoole\MysqlCdc\Schema\IndexPart;
use EasySwoole\MysqlCdc\Schema\IdentifierCase;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterOperation;

/** @internal 原主键按原列身份重绑，新增主键只引用最终列名。 */
final class PrimaryKeyResolver
{
    /** @var list<IndexPart> */
    private array $added = [];

    /** @param list<IndexPart> $original */
    public function __construct(private array $original)
    {
    }

    public function apply(AlterOperation $operation): void
    {
        $subject = $operation->subject;
        switch ($operation->type) {
            case Op::ADD_INDEX:
                if ($subject->name === 'PRIMARY') {
                    $this->add($subject->parts);
                }
                return;
            case Op::DROP_INDEX:
            case Op::DROP_CONSTRAINT:
                if (strcasecmp($subject, 'PRIMARY') === 0) {
                    $this->original = [];
                }
                return;
            case Op::RENAME_INDEX:
            case Op::ADD_FOREIGN_KEY:
                return;
            default:
                throw new SchemaException('无法应用操作：' . $operation->type->name);
        }
    }

    /** @param list<IndexPart> $parts */
    public function add(array $parts): void
    {
        if ($this->added) {
            throw new SchemaException('重复定义主键');
        }
        $this->added = $parts;
    }

    /**
     * @param array<string,Column|null> $targets 原列对应的最终列，null 表示删除
     * @param array<string,Column> $final
     * @param array<string,Column> $replaced 被同名新增列接管的旧列
     * @return list<IndexPart>
     */
    public function resolve(array $targets, array $final, array $replaced): array
    {
        if ($this->added) {
            $targets = $final;
            $replaced = [];
        }
        $members = [];
        foreach ($this->added ?: $this->original as $part) {
            $name = $part->column;
            $key = IdentifierCase::lower($name);
            if (!array_key_exists($key, $targets)) {
                throw new SchemaException("字段不存在：{$name}");
            }
            $column = $targets[$key];
            if ($column === null) {
                continue;
            }
            $length = self::prefixLength($column, $part->prefixLength, $replaced[$key] ?? null);
            $members[] = $length === $part->prefixLength && $column->name === $name
                ? $part : new IndexPart($column->name, $length, $part->descending);
        }
        return $members;
    }

    private static function prefixLength(Column $column, ?int $length, ?Column $replaced): ?int
    {
        $base = $column->columnType->base;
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

    /** 同名新增列接管旧主键时，MySQL 沿用原字段的键长度。 */
    private static function keyLength(Column $column): ?int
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
        // 旧主键长度按原字符集折算为字符数，不足一个字符时不限制新列前缀。
        return intdiv($bytes, Charset::width($column->charset)) ?: null;
    }
}
