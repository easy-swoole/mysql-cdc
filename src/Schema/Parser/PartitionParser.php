<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\Statement\PartitionExchange;
use EasySwoole\MysqlCdc\Schema\Statement\PartitionMaintenance;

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
            $s->uint(positive: true, message: '非法分区数量');
        }
        if ($s->take('SUBPARTITION')) {
            self::method($s);
            if ($s->take('SUBPARTITIONS')) {
                $s->uint(positive: true, message: '非法分区数量');
            }
        }
        if ($s->peek() === '(') {
            self::definitions($s);
        }
    }

    private static function method(TokenStream $s): void
    {
        $s->expect('BY');
        if ($s->takeAny('RANGE', 'LIST')) {
            $s->take('COLUMNS');
        } else {
            $s->take('LINEAR');
            if ($s->take('KEY')) {
                if ($s->take('ALGORITHM')) {
                    $s->expect('=');
                    $s->uint(positive: true, message: '非法分区数量');
                }
            } else {
                $s->expect('HASH');
            }
        }
        $s->skipGroup();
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

    public static function exchange(TokenStream $s): PartitionExchange
    {
        $s->expect('EXCHANGE');
        $s->expect('PARTITION');
        $partition = $s->identifier();
        $s->expect('WITH');
        $s->expect('TABLE');
        $table = $s->tableName();
        if ($s->takeAny('WITH', 'WITHOUT')) {
            $s->expect('VALIDATION');
        }
        return new PartitionExchange($partition, $table);
    }

    /** 分区维护的逗号连接分区名，须在普通 ALTER 子句切分之前识别。 */
    public static function maintenance(TokenStream $s): ?PartitionMaintenance
    {
        $names = [];
        $all = false;
        $count = null;
        $op = strtoupper($s->peek() ?? '');
        if ($s->starts('PARTITION', 'BY')) {
            self::layout($s);
        } elseif ($s->takeAny('DISCARD', 'IMPORT')) {
            if ($s->take('PARTITION') && !($all = $s->take('ALL'))) {
                do {
                    $names[] = $s->identifier();
                } while ($s->takeNameSeparator());
            }
            $s->expect('TABLESPACE');
        } elseif ($s->take('REMOVE')) {
            $s->expect('PARTITIONING');
        } elseif ($s->take('COALESCE')) {
            $s->expect('PARTITION');
            $count = $s->uint(positive: true, message: '非法分区数量');
        } elseif ($s->starts('ADD', 'PARTITION')) {
            $s->next();
            $s->next();
            $s->ifExists(true);
            if ($s->take('PARTITIONS')) {
                $s->uint(positive: true, message: '非法分区数量');
            } else {
                self::definitions($s);
            }
        } elseif ($s->isWord('DROP', 'REORGANIZE', 'ANALYZE', 'CHECK', 'OPTIMIZE', 'REPAIR', 'REBUILD', 'TRUNCATE')
            && $s->starts($op, 'PARTITION')) {
            $s->next();
            $s->next();
            $s->ifExists();
            if (!($all = $s->take('ALL'))) {
                do {
                    $names[] = $s->identifier();
                } while ($s->takeNameSeparator());
            }
            if ($op === 'REORGANIZE') {
                $s->expect('INTO');
                self::definitions($s);
            }
        } else {
            return null;
        }
        return new PartitionMaintenance($op, $names, $all, $count);
    }
}
