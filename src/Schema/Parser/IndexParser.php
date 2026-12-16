<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterOperation;
use EasySwoole\MysqlCdc\Schema\Statement\IndexDefinition;

/** @internal 索引快照与 information_schema.STATISTICS 一致，函数键的 COLUMN_NAME 为 NULL。 */
final class IndexParser
{
    public static function definition(TokenStream $s): ?AlterOperation
    {
        $constraint = null;
        $optional = false;
        if ($s->take('CONSTRAINT')) {
            $optional = $s->ifExists(true);
            if (!in_array(strtoupper($s->peek() ?? ''), ['PRIMARY','UNIQUE','CHECK','FOREIGN'], true)) {
                $constraint = $s->identifier();
            }
        }
        if ($s->take('CHECK')) {
            self::check($s);
            return null;
        }
        if ($s->take('FOREIGN')) {
            $s->expect('KEY');
            $name = $s->peek() === '(' ? null : $s->identifier();
            $group = $s->group();
            $columns = [];
            do {
                $columns[] = $group->identifier();
            } while ($group->take(','));
            $group->finish();
            $s->expect('REFERENCES');
            self::references($s);
            return new AlterOperation(AlterOperationType::ADD_FOREIGN_KEY, new IndexDefinition($name ?? $constraint, $columns));
        }
        $primary = $s->take('PRIMARY');
        $unique = $primary || $s->take('UNIQUE');
        $spatial = $s->take('SPATIAL');
        $fulltext = $s->take('FULLTEXT');
        if ($primary) {
            $s->expect('KEY');
        } elseif (!$s->take('KEY') && !$s->take('INDEX') && !$unique && !$spatial && !$fulltext) {
            throw new SchemaException('不支持的约束定义');
        }
        $optional = $s->ifExists(true) || $optional;
        $name = $s->peek() === '(' || $s->starts('USING') ? $constraint : $s->identifier();
        $name = $primary ? 'PRIMARY' : $name;
        $kind = $fulltext ? IndexType::FULLTEXT : ($spatial ? IndexType::SPATIAL : IndexType::BTREE);
        return new AlterOperation(
            AlterOperationType::ADD_INDEX, self::parse($s, $name, $unique, $kind), optional: $optional,
        );
    }

    public static function check(TokenStream $s): void
    {
        $s->group();
        if ($s->take('NOT')) {
            $s->expect('ENFORCED');
        } else {
            $s->take('ENFORCED');
        }
    }

    public static function references(TokenStream $s): void
    {
        $s->qualifiedName();
        if ($s->peek() === '(') {
            $s->group();
        }
        if ($s->take('MATCH')) {
            $s->identifier();
        }
        while ($s->take('ON')) {
            if (!$s->take('UPDATE')) {
                $s->expect('DELETE');
            }
            if ($s->take('SET')) {
                if (!$s->take('NULL')) {
                    $s->expect('DEFAULT');
                }
            } elseif ($s->take('NO')) {
                $s->expect('ACTION');
            } elseif (!$s->take('CASCADE')) {
                $s->expect('RESTRICT');
            }
        }
    }

    public static function algorithm(TokenStream $s): ?IndexType
    {
        if (!$s->take('USING')) {
            return null;
        }
        $name = strtoupper($s->identifier());
        return match ($name) {
            'HASH' => IndexType::HASH,
            'BTREE' => IndexType::BTREE,
            'RTREE' => IndexType::SPATIAL,
            default => throw new SchemaException("不支持的索引算法：{$name}"),
        };
    }

    public static function parse(
        TokenStream $s,
        ?string $name,
        bool $unique,
        IndexType $kind,
        ?IndexType $algorithm = null,
    ): IndexDefinition {
        $algorithm ??= self::algorithm($s);
        $group = $s->group();
        $columns = $prefixes = [];
        do {
            $i = count($columns);
            if ($group->peek() === '(') {
                if ($group->group()->peek() === null || $name === 'PRIMARY') {
                    throw new SchemaException('非法函数索引');
                }
                $columns[] = null;
            } else {
                $columns[] = $group->qualifiedName();
                if ($group->peek() === '(') {
                    $part = $group->group();
                    $length = $part->next();
                    if (!preg_match('/^[1-9][0-9]*$/D', $length)) {
                        throw new SchemaException('非法索引前缀长度');
                    }
                    $part->finish();
                    $prefixes[$i] = (int) $length;
                }
            }
            if (!$group->take('DESC')) {
                $group->take('ASC');
            }
        } while ($group->take(','));
        $group->finish();
        // 列表后的 USING 优先于列表前的声明。
        $algorithm = self::options($s) ?? $algorithm;
        if ($kind === IndexType::BTREE && $algorithm !== null) {
            $kind = $algorithm;
        }
        return new IndexDefinition($name, $columns, $unique, $prefixes, $kind, $algorithm !== null);
    }

    public static function options(TokenStream $s): ?IndexType
    {
        $algorithm = null;
        while ($s->peek() !== null && $s->peek() !== ',') {
            if ($s->take('VISIBLE') || $s->take('INVISIBLE')) {
                continue;
            }
            if ($s->starts('USING')) {
                $algorithm = self::algorithm($s);
                continue;
            }
            if ($s->take('WITH')) {
                $s->expect('PARSER');
            } elseif (!$s->take('KEY_BLOCK_SIZE') && !$s->take('COMMENT')
                && !$s->take('ENGINE_ATTRIBUTE') && !$s->take('SECONDARY_ENGINE_ATTRIBUTE')
                && !$s->take('ALGORITHM') && !$s->take('LOCK')) {
                break;
            }
            $s->take('=');
            $s->value();
        }
        return $algorithm;
    }
}
