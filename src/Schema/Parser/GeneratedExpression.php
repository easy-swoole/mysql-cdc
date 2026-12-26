<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\SchemaException;

/** @internal 将支持的生成列表达式写成 MySQL 的 GENERATION_EXPRESSION 形式。 */
final class GeneratedExpression
{
    private const PRIORITY = ['+' => 1, '-' => 1, '*' => 2, '/' => 2, '%' => 2];

    /** @return array{string,bool} 表达式文本及是否已规范化。 */
    public static function parse(TokenStream $s): array
    {
        // group 已经校验括号与词法边界。仅格式化可识别的表达式，其他表达式原样存档。
        try {
            return [self::format($s), true];
        } catch (SchemaException) {
            return [$s->source(), false];
        }
    }

    private static function format(TokenStream $s): string
    {
        $value = self::expression($s);
        $s->finish();
        return $value;
    }

    private static function expression(TokenStream $s, int $minimum = 1): string
    {
        $value = self::atom($s);
        while (($priority = self::PRIORITY[$s->peek() ?? ''] ?? 0) >= $minimum) {
            $operator = $s->next();
            $right = self::expression($s, $priority + 1);
            $value = "({$value} {$operator} {$right})";
        }
        return $value;
    }

    private static function atom(TokenStream $s): string
    {
        if ($s->peek() === '(') {
            return self::format($s->group());
        }
        if ($s->take('-')) {
            return '-(' . self::atom($s) . ')';
        }
        if ($s->token()?->type === TokenType::STRING) {
            $literal = strtr($s->value(), [
                "\\" => "\\\\", "'" => "\\'", "\n" => "\\n", "\r" => "\\r", "\0" => "\\0",
            ]);
            return "_utf8mb4\\'" . addcslashes($literal, "\\'") . "\\'";
        }
        if ($s->token()?->type === TokenType::NUMBER) {
            return $s->next();
        }
        if ($s->take('NULL')) {
            return 'NULL';
        }
        if ($s->isWord('TRUE', 'FALSE')) {
            return strtolower($s->next());
        }
        $offset = $s->sqlOffset();
        $name = $s->identifier();
        if ($s->peek() !== '(') {
            $column = '`' . str_replace('`', '``', $name) . '`';
            $unquote = $s->take('->>');
            if ($unquote || $s->take('->')) {
                $json = 'json_extract(' . $column . ',' . self::atom($s) . ')';
                return $unquote ? 'json_unquote(' . $json . ')' : $json;
            }
            return $column;
        }
        $function = strtolower($name);
        if (!in_array($function, ['length','char_length','md5','upper','lower','concat','abs','coalesce','ifnull','year','month','dayofmonth',
            'round','json_extract','json_unquote'], true)) {
            throw new SchemaException("不支持的生成列函数：{$name}", sqlOffset: $offset);
        }
        $args = $s->group();
        $values = [];
        do {
            $values[] = self::expression($args);
        } while ($args->take(','));
        $args->finish();
        return $function . '(' . implode(',', $values) . ')';
    }
}
