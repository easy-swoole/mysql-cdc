<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Sql;

use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\Exception\SqlGenerationException;
use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum as Type;

/** @internal 业务字节以十六进制绑定，不依赖连接字符集和反斜线模式。 */
final class ValueEncoder
{
    // 先指定精确参数类型，避免预处理把第 64 位为 1 的字符串按有符号整数截断。
    private const UINT64 = 'CAST(CAST(? AS DECIMAL(20,0)) AS UNSIGNED)';

    /** @return array{string,int|float|string|null} 表达式仅含一个参数标记。 */
    public static function encode(Event $event, Column $column, int|float|string|null $value, bool $locator): array
    {
        $type = $column->columnType;
        $base = $type->base;
        // 空间和 JSON 值的等值比较不能作为普通列的精确定位条件。
        if ($locator && ($base === Type::JSON || $base->isSpatial())) {
            throw new SqlGenerationException('UNSUPPORTED_VALUE', $event, $column->name);
        }
        if ($value === null || is_int($value) || (is_float($value) && is_finite($value))) {
            return ['?', $value];
        }
        if (!is_string($value)) {
            throw new SqlGenerationException('UNSUPPORTED_VALUE', $event, $column->name);
        }
        if ($base === Type::ENUM || $base === Type::SET) {
            $numbers = $locator ? $event->beforeMembers : $event->afterMembers;
            $number = $numbers[$column->name] ?? self::memberNumber($base, $type->members, $value);
            if ($number !== null && !($base === Type::ENUM && $number === 0)) {
                $expression = $base === Type::SET && count($type->members) === 64
                    ? self::UINT64 : 'CAST(? AS UNSIGNED)';
                return [$expression, (string) $number];
            }
        } elseif ($type->isBinary()) {
            return ['UNHEX(?)', strtoupper(bin2hex($value))];
        } elseif ($type->isCharacter()) {
            $cs = $column->charset;
            $collation = $column->collation;
            if (preg_match('/^[a-z0-9_]+$/iD', $cs ?? '') && preg_match('/^[a-z0-9_]+$/iD', $collation ?? '')) {
                $suffix = $locator ? " COLLATE {$collation}" : '';
                return ["CONVERT(UNHEX(?) USING {$cs}){$suffix}", strtoupper(bin2hex($value))];
            }
        } elseif ($base === Type::JSON) {
            return ['CAST(CONVERT(UNHEX(?) USING utf8mb4) AS JSON)', strtoupper(bin2hex($value))];
        } elseif ($base->isSpatial()) {
            if (strlen($value) > 4 && substr($value, 0, 4) === "\0\0\0\0") {
                return ['ST_GeomFromWKB(UNHEX(?), 0)', strtoupper(bin2hex(substr($value, 4)))];
            }
        } elseif ($base === Type::DECIMAL && preg_match('/^-?[0-9]+(?:\.[0-9]+)?$/D', $value)) {
            return ["CAST(? AS DECIMAL({$type->precision},{$type->scale}))", $value];
        } elseif (($base === Type::BIT || $base === Type::BIGINT) && preg_match('/^[0-9]+$/D', $value)) {
            return [self::UINT64, $value];
        } elseif ($type->isTemporal() && preg_match('/^[0-9 :.\-]+$/D', $value)) {
            return ['?', $value];
        }
        throw new SqlGenerationException('UNSUPPORTED_VALUE', $event, $column->name);
    }

    private static function memberNumber(Type $base, array $members, string $value): ?string
    {
        if ($base === Type::ENUM) {
            $index = array_search($value, $members, true);
            return $value === '' || $index === false || count(array_keys($members, $value, true)) !== 1
                ? null : (string) ($index + 1);
        }
        if ($value === '') {
            return in_array('', $members, true) ? null : '0';
        }
        $mask = 0;
        foreach (explode(',', $value) as $member) {
            $indexes = array_keys($members, $member, true);
            if (count($indexes) !== 1) {
                return null;
            }
            $mask |= 1 << $indexes[0];
        }
        return sprintf('%u', $mask);
    }
}
