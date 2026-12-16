<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\ColumnAttributes;
use EasySwoole\MysqlCdc\Schema\Enum\GeneratedType;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\ColumnDefinition;

/** @internal 仅识别字段声明，默认字符集由构建阶段确定。 */
final class ColumnParser
{
    public static function parse(TokenStream $s): ColumnDefinition
    {
        $name = $s->qualifiedName();
        $serial = $s->starts('SERIAL');
        $national = $s->take('NATIONAL') || $s->starts('NCHAR') || $s->starts('NVARCHAR');
        $type = TypeParser::parse($s);
        $generated = null;
        $expression = '';
        $normalized = true;
        $nullable = $serial ? false : null;
        $unique = $auto = $serial;
        $notSecondary = $primary = $binary = $invisible = $generatedDefault = false;
        $charset = $national ? 'utf8mb3' : null;
        $collation = $update = null;
        while ($s->peek() !== null && !in_array(strtoupper($s->peek()), [',', 'FIRST', 'AFTER'], true)) {
            if ($s->take('NOT')) {
                if ($s->take('SECONDARY')) {
                    $notSecondary = true;
                    continue;
                }
                $s->expect('NULL');
                $nullable = false;
            } elseif ($s->take('NULL')) {
                $nullable = true;
            } elseif ($s->take('AUTO_INCREMENT')) {
                $auto = true;
                $nullable = false;
            } elseif ($s->take('SERIAL')) {
                $s->expect('DEFAULT');
                $s->expect('VALUE');
                $unique = $auto = true;
                $nullable = false;
            } elseif ($s->take('KEY')) {
                $primary = true;
            } elseif ($s->take('PRIMARY')) {
                $s->expect('KEY');
                $primary = true;
            } elseif ($s->take('UNIQUE')) {
                $s->take('KEY');
                $unique = true;
            } elseif ($s->take('ASCII')) {
                $charset = 'latin1';
            } elseif ($s->take('UNICODE')) {
                $charset = 'ucs2';
            } elseif ($s->take('BYTE')) {
                $charset = 'binary';
            } elseif ($s->take('BINARY')) {
                $binary = true;
            } elseif ($s->take('CHARACTER') || $s->take('CHAR')) {
                $s->expect('SET');
                $charset = $s->value();
            } elseif ($s->take('CHARSET')) {
                $charset = $s->value();
            } elseif ($s->take('COLLATE')) {
                $collation = $s->value();
            } elseif ($s->take('SRID') || $s->take('STORAGE') || $s->take('COLUMN_FORMAT')
                || $s->take('ENGINE_ATTRIBUTE') || $s->take('SECONDARY_ENGINE_ATTRIBUTE')) {
                $s->take('=');
                $s->value();
            } elseif ($s->take('COMMENT')) {
                $s->value();
            } elseif ($s->starts('GENERATED') || $s->starts('AS')) {
                if ($s->take('GENERATED')) {
                    $s->expect('ALWAYS');
                }
                $s->expect('AS');
                [$expression, $normalized] = GeneratedExpression::parse($s->group());
                if ($s->take('STORED')) {
                    $generated = GeneratedType::STORED;
                } else {
                    $s->take('VIRTUAL');
                    $generated = GeneratedType::VIRTUAL;
                }
            } elseif ($s->take('REFERENCES')) {
                IndexParser::references($s);
            } elseif ($s->take('CHECK')) {
                IndexParser::check($s);
            } elseif ($s->take('DEFAULT')) {
                $generatedDefault = self::defaultValue($s);
            } elseif ($s->take('ON')) {
                $s->expect('UPDATE');
                if (!in_array(strtoupper($s->peek() ?? ''), ['CURRENT_TIMESTAMP','LOCALTIME','LOCALTIMESTAMP','NOW'], true)) {
                    throw new SchemaException('不支持的 ON UPDATE 表达式');
                }
                $update = self::timestamp($s);
            } elseif ($s->take('INVISIBLE')) {
                $invisible = true;
            } elseif ($s->take('VISIBLE')) {
                $invisible = false;
            } else {
                throw new SchemaException("字段 {$name} 不支持的属性：" . $s->peek());
            }
        }
        $first = $s->take('FIRST');
        $after = $s->take('AFTER') ? $s->identifier() : null;
        $attributes = new ColumnAttributes(
            $generated, $expression, $normalized, $generatedDefault, $update, $auto, $notSecondary, $invisible,
        );
        return new ColumnDefinition(
            $name, $type, $nullable, $charset, $collation, $binary, $primary, $unique, $attributes, $first, $after,
        );
    }

    private static function timestamp(TokenStream $s): string
    {
        $s->next();
        if ($s->peek() !== '(') {
            return 'CURRENT_TIMESTAMP';
        }
        $group = $s->group();
        $precision = $group->peek() === null ? '0' : $group->next();
        $group->finish();
        return $precision === '0' ? 'CURRENT_TIMESTAMP' : "CURRENT_TIMESTAMP({$precision})";
    }

    /** 结构只记录 EXTRA 中的表达式标志，不保存默认值。 */
    public static function defaultValue(TokenStream $s): bool
    {
        if ($s->peek() === '(') {
            $s->group();
            return true;
        }
        if (in_array(strtoupper($s->peek() ?? ''), ['CURRENT_TIMESTAMP','LOCALTIME','LOCALTIMESTAMP','NOW'], true)) {
            self::timestamp($s);
            return true;
        }
        if ($s->take('NULL') || $s->take('TRUE') || $s->take('FALSE')) {
            return false;
        }
        if (!$s->take('-')) {
            $s->take('+');
        }
        if (str_starts_with($s->peek() ?? '', '_')) {
            $s->next();
        }
        $s->take('N');
        if ($s->token()?->type === TokenType::STRING) {
            $s->value();
        } else {
            $token = $s->read();
            if (!in_array($token->type, [TokenType::NUMBER, TokenType::HEX, TokenType::BIT], true)) {
                throw new SchemaException("暂不支持的默认值：{$token->raw}");
            }
        }
        return false;
    }
}
