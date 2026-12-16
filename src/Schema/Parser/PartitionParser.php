<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\SchemaException;

/**
 * @internal 分区表达式不参与列映射。只在已知语法位置消费括号，不能吞掉后续列操作。
 * 本类仅处理结构，交换或清空分区导致的数据变化由事件消费方处理。
 */
final class PartitionParser
{
    public static function layout(TokenStream $s): void
    {
        $s->expect('PARTITION');
        self::method($s);
        if ($s->take('PARTITIONS')) {
            self::number($s);
        }
        if ($s->take('SUBPARTITION')) {
            self::method($s);
            if ($s->take('SUBPARTITIONS')) {
                self::number($s);
            }
        }
        if ($s->peek() === '(') {
            self::definitions($s);
        }
    }

    private static function method(TokenStream $s): void
    {
        $s->expect('BY');
        if ($s->take('RANGE') || $s->take('LIST')) {
            $s->take('COLUMNS');
        } else {
            $s->take('LINEAR');
            if ($s->take('KEY')) {
                if ($s->take('ALGORITHM')) {
                    $s->expect('=');
                    self::number($s);
                }
            } else {
                $s->expect('HASH');
            }
        }
        $s->group();
    }

    private static function number(TokenStream $s): void
    {
        if (!preg_match('/^[1-9][0-9]*$/D', $s->next())) {
            throw new SchemaException('非法分区数量');
        }
    }

    private static function definitions(TokenStream $s): void
    {
        $body = $s->group();
        do {
            $part = $body->clause();
            $part->expect('PARTITION');
            $part->identifier();
            // VALUES、分区存储选项和子分区均在当前定义内部。
        } while ($body->take(','));
        $body->finish();
    }

    /** 分区维护的逗号连接分区名，须在普通 ALTER 子句切分之前识别。 */
    public static function maintenance(TokenStream $s): bool
    {
        $op = strtoupper($s->peek() ?? '');
        if ($s->starts('PARTITION', 'BY')) {
            self::layout($s);
        } elseif ($s->take('DISCARD') || $s->take('IMPORT')) {
            if ($s->take('PARTITION')) {
                do {
                    $s->identifier();
                } while ($s->take(','));
            }
            $s->expect('TABLESPACE');
        } elseif ($s->take('REMOVE')) {
            $s->expect('PARTITIONING');
        } elseif ($s->take('COALESCE')) {
            $s->expect('PARTITION');
            self::number($s);
        } elseif ($s->take('EXCHANGE')) {
            $s->expect('PARTITION');
            $s->identifier();
            $s->expect('WITH');
            $s->expect('TABLE');
            $s->qualifiedName();
            if ($s->take('WITH') || $s->take('WITHOUT')) {
                $s->expect('VALIDATION');
            }
        } elseif ($s->starts('ADD', 'PARTITION')) {
            $s->next();
            $s->next();
            $s->ifExists(true);
            if ($s->take('PARTITIONS')) {
                self::number($s);
            } else {
                self::definitions($s);
            }
        } elseif (in_array($op, ['DROP','REORGANIZE','ANALYZE','CHECK','OPTIMIZE','REPAIR','REBUILD','TRUNCATE'], true)
            && $s->starts($op, 'PARTITION')) {
            $s->next();
            $s->next();
            $s->ifExists();
            do {
                $s->identifier();
            } while ($s->take(','));
            if ($op === 'REORGANIZE') {
                $s->expect('INTO');
                self::definitions($s);
            }
        } else {
            return false;
        }
        return true;
    }
}
