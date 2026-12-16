<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum;

/** 已按 MySQL 规则归一化的字段类型。成员保存实际值，输出字典时再转义。 */
final class ColumnType
{
    public readonly ?int $precision;
    public readonly ?int $fsp;

    /** @param list<string> $members */
    public function __construct(
        public readonly ColumnTypeEnum $base,
        public readonly ?int $length = null,
        public readonly ?int $scale = null,
        public readonly bool $unsigned = false,
        public readonly bool $zerofill = false,
        public readonly array $members = [],
    ) {
        $this->precision = in_array($base, [ColumnTypeEnum::DECIMAL, ColumnTypeEnum::FLOAT, ColumnTypeEnum::DOUBLE], true)
            ? $length : null;
        $this->fsp = $base->hasFractionalSeconds()
            ? ($length ?? 0) : null;
    }

    public function isInteger(): bool
    {
        return $this->base->isInteger();
    }

    public function isNumeric(): bool
    {
        return $this->base->isNumeric();
    }

    public function isTemporal(): bool
    {
        return $this->fsp !== null || in_array($this->base->value, ['year', 'date'], true);
    }

    public function isBinary(): bool
    {
        return in_array($this->base->value, ['binary', 'varbinary', 'tinyblob', 'blob', 'mediumblob', 'longblob'], true);
    }

    public function isCharacter(): bool
    {
        return $this->base->isCharacter();
    }

    public function toColumnTypeString(): string
    {
        $type = $this->base->value;
        if ($this->members) {
            $values = [];
            foreach ($this->members as $value) {
                $values[] = "'" . strtr($value, [
                    "'" => "''", "\\" => "\\\\", "\n" => "\\n", "\r" => "\\r", "\0" => "\\0",
                ]) . "'";
            }
            $type .= '(' . implode(',', $values) . ')';
        } elseif ($this->length !== null) {
            $type .= '(' . $this->length . ($this->scale === null ? '' : ',' . $this->scale) . ')';
        }
        return $type . ($this->zerofill ? ' unsigned zerofill' : ($this->unsigned ? ' unsigned' : ''));
    }
}
