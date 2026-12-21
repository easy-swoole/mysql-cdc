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
        $this->precision = ($base === ColumnTypeEnum::DECIMAL || $base->isFloatingPoint())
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
        return $this->base->isTemporal();
    }

    public function isBinary(): bool
    {
        return $this->base->isBinary();
    }

    public function isCharacter(): bool
    {
        return $this->base->isCharacter();
    }

    public function toColumnTypeString(bool $binaryMembers = false): string
    {
        $type = $this->base->value;
        if ($this->members) {
            $values = [];
            foreach ($this->members as $value) {
                if ($binaryMembers) {
                    // 列定义写入 JSON 时不能假定成员是合法的 UTF-8。
                    $values[] = "X'" . bin2hex($value) . "'";
                    continue;
                }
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
