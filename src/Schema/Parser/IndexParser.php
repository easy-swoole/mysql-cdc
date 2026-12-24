<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\IndexPart;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterOperation;
use EasySwoole\MysqlCdc\Schema\Statement\ForeignKeyDefinition;
use EasySwoole\MysqlCdc\Schema\Statement\IndexDefinition;

/** @internal 索引快照与 information_schema.STATISTICS 一致，函数键的 COLUMN_NAME 为 NULL。 */
final class IndexParser
{
    /**
     * 只读取 SHOW CREATE TABLE 的索引声明，跳过列定义、约束和表选项。
     * @return \Generator<string, IndexDefinition>
     */
    public static function fromShowCreate(string $ddl, int $version): \Generator
    {
        $s = Lexer::scan($ddl, $version);
        $s->expect('CREATE');
        $s->expect('TABLE');
        $s->qualifiedName();
        $body = $s->group();
        do {
            $clause = $body->clause();
            if ($clause->isWord('PRIMARY', 'KEY', 'UNIQUE', 'FULLTEXT', 'SPATIAL')) {
                $index = self::definition($clause)->subject;
                yield $index->name => $index;
            }
        } while ($body->take(','));
        $body->finish();
    }

    public static function definition(TokenStream $s): ?AlterOperation
    {
        $constraint = null;
        $optional = false;
        if ($s->take('CONSTRAINT')) {
            $optional = $s->ifExists(true);
            if (!$s->isWord('PRIMARY', 'UNIQUE', 'CHECK', 'FOREIGN')) {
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
            $cascading = self::references($s);
            return new AlterOperation(AlterOperationType::ADD_FOREIGN_KEY,
                new ForeignKeyDefinition($constraint, $name, $columns, $cascading));
        }
        $primary = $s->take('PRIMARY');
        $unique = $primary || $s->take('UNIQUE');
        $spatial = $s->take('SPATIAL');
        $fulltext = $s->take('FULLTEXT');
        if ($primary) {
            $s->expect('KEY');
        } elseif (!$s->takeAny('KEY', 'INDEX') && !$unique && !$spatial && !$fulltext) {
            throw $s->error('不支持的约束定义');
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
        $s->skipGroup();
        if ($s->take('NOT')) {
            $s->expect('ENFORCED');
        } else {
            $s->take('ENFORCED');
        }
    }

    public static function references(TokenStream $s): bool
    {
        $s->qualifiedName();
        if ($s->peek() === '(') {
            $s->skipGroup();
        }
        if ($s->take('MATCH')) {
            $s->identifier();
        }
        $cascading = false;
        while ($s->take('ON')) {
            if (!$s->take('UPDATE')) {
                $s->expect('DELETE');
            }
            if ($s->take('SET')) {
                if ($s->take('NULL')) {
                    $cascading = true;
                } else {
                    $s->expect('DEFAULT');
                }
            } elseif ($s->take('NO')) {
                $s->expect('ACTION');
            } elseif ($s->take('CASCADE')) {
                $cascading = true;
            } else {
                $s->expect('RESTRICT');
            }
        }
        return $cascading;
    }

    public static function algorithm(TokenStream $s): ?IndexType
    {
        if (!$s->take('USING')) {
            return null;
        }
        $offset = $s->sqlOffset();
        $name = strtoupper($s->identifier());
        return match ($name) {
            'HASH' => IndexType::HASH,
            'BTREE' => IndexType::BTREE,
            'RTREE' => IndexType::SPATIAL,
            default => throw new SchemaException("不支持的索引算法：{$name}", sqlOffset: $offset),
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
        $parts = [];
        do {
            $column = $length = null;
            if ($group->peek() === '(') {
                $offset = $group->sqlOffset();
                if ($group->group()->peek() === null || $name === 'PRIMARY') {
                    throw new SchemaException('非法函数索引', sqlOffset: $offset);
                }
            } else {
                $column = $group->qualifiedName();
                if ($group->peek() === '(') {
                    $part = $group->group();
                    $length = $part->uint(positive: true, message: '非法索引前缀长度');
                    $part->finish();
                }
            }
            $descending = $group->take('DESC');
            if (!$descending) {
                $group->take('ASC');
            }
            $parts[] = new IndexPart($column, $length, $descending);
        } while ($group->take(','));
        $group->finish();
        // 列表后的 USING 优先于列表前的声明。
        $algorithm = self::options($s) ?? $algorithm;
        if ($kind === IndexType::BTREE && $algorithm !== null) {
            $kind = $algorithm;
        }
        return new IndexDefinition($name, $parts, $unique, $kind, $algorithm !== null);
    }

    public static function options(TokenStream $s): ?IndexType
    {
        $algorithm = null;
        while ($s->peek() !== null && $s->peek() !== ',') {
            if ($s->takeAny('VISIBLE', 'INVISIBLE')) {
                continue;
            }
            if ($s->starts('USING')) {
                $algorithm = self::algorithm($s);
                continue;
            }
            if ($s->take('WITH')) {
                $s->expect('PARSER');
            } elseif (!$s->takeAny(
                'KEY_BLOCK_SIZE', 'COMMENT', 'ENGINE_ATTRIBUTE', 'SECONDARY_ENGINE_ATTRIBUTE', 'ALGORITHM', 'LOCK',
            )) {
                break;
            }
            $s->take('=');
            $s->value();
        }
        return $algorithm;
    }
}
