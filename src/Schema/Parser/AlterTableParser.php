<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType as Op;
use EasySwoole\MysqlCdc\Schema\Statement\AlterOperation;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CharsetOption;
use EasySwoole\MysqlCdc\Schema\Statement\TableName;

/** @internal 只收集操作，解析期间不读取原表。 */
final class AlterTableParser
{
    public static function parse(TokenStream $s, TableName $table): AlterTable
    {
        $optional = $s->ifExists();
        $operations = [];
        $maintenance = null;
        // Maxwell 语料中的 MariaDB 锁等待选项不改变表定义。
        if ($s->take('WAIT')) {
            $s->uint(message: '非法 WAIT 秒数');
        } else {
            $s->take('NOWAIT');
        }
        do {
            if ($s->peek() === null) {
                throw $s->error('缺少 ALTER TABLE 子句');
            }
            if ($s->isWord('EXCHANGE')) {
                return new AlterTable($table, $operations, $optional, PartitionParser::exchange($s));
            }
            if (($maintenance = PartitionParser::maintenance($s)) !== null) {
                break;
            }
            if ($s->take('ORDER')) {
                $s->expect('BY');
                do {
                    $s->qualifiedName();
                    $s->takeAny('ASC', 'DESC');
                } while ($s->takeNameSeparator());
                break;
            }
            $clause = $s->clause(true);
            if ($clause->take('CONVERT')) {
                $clause->expect('TO');
                if (!$clause->take('CHARSET')) {
                    if (!$clause->take('CHAR')) {
                        $clause->expect('CHARACTER');
                    }
                    $clause->expect('SET');
                }
                $charset = $clause->take('DEFAULT') ? null : $clause->value();
                $collation = $clause->take('COLLATE') ? $clause->value() : null;
                $operations[] = new AlterOperation(Op::CONVERT_CHARSET, new CharsetOption($charset, $collation));
            } elseif ($clause->take('ADD')) {
                array_push($operations, ...TableDefinitionParser::definition($clause));
            } else {
                $operation = match (true) {
                    $clause->take('DROP') => self::drop($clause),
                    $clause->take('RENAME') => self::rename($clause),
                    $clause->take('ALTER') => self::alter($clause),
                    $clause->take('MODIFY') => self::modify($clause, true),
                    $clause->take('CHANGE') => self::modify($clause, false),
                    default => new AlterOperation(Op::TABLE_OPTIONS, SchemaOptions::table($clause)),
                };
                if ($operation !== null) {
                    $operations[] = $operation;
                }
            }
            $clause->finish();
        } while ($s->take(','));
        if ($s->peek() !== null) {
            $maintenance = PartitionParser::maintenance($s);
        }
        if ($s->take(',')) {
            throw $s->error('不支持的 DDL 片段：' . ($s->peek() ?? ','));
        }
        return new AlterTable($table, $operations, $optional, maintenance: $maintenance);
    }

    private static function drop(TokenStream $s): ?AlterOperation
    {
        if ($s->take('FOREIGN')) {
            $s->expect('KEY');
            $s->ifExists();
            $s->identifier();
            return null;
        }
        if ($s->take('CONSTRAINT')) {
            $s->ifExists();
            return new AlterOperation(Op::DROP_CONSTRAINT, $s->identifier());
        }
        if ($s->take('CHECK')) {
            $s->identifier();
            return null;
        }
        if ($s->take('PRIMARY')) {
            $s->expect('KEY');
            return new AlterOperation(Op::DROP_INDEX, 'PRIMARY');
        }
        if ($s->takeAny('INDEX', 'KEY')) {
            $optional = $s->ifExists();
            return new AlterOperation(Op::DROP_INDEX, $s->identifier(), optional: $optional);
        }
        $s->take('COLUMN');
        $optional = $s->ifExists();
        $column = $s->qualifiedName();
        $s->takeAny('CASCADE', 'RESTRICT');
        return new AlterOperation(Op::DROP_COLUMN, $column, optional: $optional);
    }

    private static function rename(TokenStream $s): AlterOperation
    {
        if ($s->take('COLUMN')) {
            $op = Op::RENAME_COLUMN;
        } elseif ($s->takeAny('INDEX', 'KEY')) {
            $op = Op::RENAME_INDEX;
        } else {
            $s->takeAny('TO', 'AS');
            return new AlterOperation(Op::RENAME_TABLE, $s->tableName());
        }
        $from = $s->identifier();
        $s->expect('TO');
        return new AlterOperation($op, $s->identifier(), $from);
    }

    private static function alter(TokenStream $s): ?AlterOperation
    {
        if ($s->takeAny('CHECK', 'CONSTRAINT')) {
            $s->identifier();
            $s->take('NOT');
            $s->expect('ENFORCED');
            return null;
        }
        if ($s->take('INDEX')) {
            $s->identifier();
            if (!$s->take('VISIBLE')) {
                $s->expect('INVISIBLE');
            }
            return null;
        }
        $s->take('COLUMN');
        $column = $s->identifier();
        if ($s->take('SET')) {
            if ($s->isWord('VISIBLE', 'INVISIBLE')) {
                return new AlterOperation(Op::SET_INVISIBLE, $column, flag: strcasecmp($s->next(), 'INVISIBLE') === 0);
            }
            $s->expect('DEFAULT');
            $generated = ColumnParser::defaultValue($s);
        } else {
            $s->expect('DROP');
            $s->expect('DEFAULT');
            $generated = false;
        }
        return new AlterOperation(Op::SET_DEFAULT, $column, flag: $generated);
    }

    private static function modify(TokenStream $s, bool $modify): AlterOperation
    {
        $s->take('COLUMN');
        $optional = $s->ifExists();
        $old = $modify ? null : $s->qualifiedName();
        $definition = ColumnParser::parse($s);
        return new AlterOperation($modify ? Op::MODIFY_COLUMN : Op::CHANGE_COLUMN, $definition, $old ?? $definition->name, $optional);
    }
}
