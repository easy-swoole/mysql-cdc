<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\Statement\AlterDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\AlterOperation;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CreateDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\CreateTable;
use EasySwoole\MysqlCdc\Schema\Statement\DropDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\DropTable;
use EasySwoole\MysqlCdc\Schema\Statement\RenameTable;
use EasySwoole\MysqlCdc\Schema\Statement\SkippedStatement;
use EasySwoole\MysqlCdc\Schema\Statement\TableOptions;
use EasySwoole\MysqlCdc\Schema\Statement\TruncateTable;
use EasySwoole\MysqlCdc\Schema\Statement\ViewNames;

/** 无状态入口。解析时保留未限定的库名，应用时才结合默认库解析。 */
final class DdlParser
{
    public static function parse(string $sql, ?int $serverVersion = null, string $sqlMode = ''): DdlStatementInterface
    {
        $s = Lexer::scan($sql, $serverVersion, $sqlMode);
        $statement = self::tryParseTokens($s);
        if ($statement !== null) {
            return $statement;
        }
        if ($s->isWord('CREATE', 'ALTER', 'DROP')) {
            $action = strtoupper($s->next());
            throw $s->error("不支持的 {$action} 对象：" . $s->peek());
        }
        throw $s->error('不支持的 DDL：' . $s->peek());
    }

    /** @internal 只对非目标语句返回 null。保留调用方的游标，目标语法错误直接抛出。 */
    public static function tryParseTokens(TokenStream $tokens): ?DdlStatementInterface
    {
        $s = clone $tokens;
        $statement = match (true) {
            $s->peek() === null && $s->skippedVersion => new SkippedStatement(),
            $s->take('CREATE') => self::create($s),
            $s->take('ALTER') => self::alter($s),
            $s->take('RENAME') => self::rename($s),
            $s->take('DROP') => self::drop($s),
            $s->take('TRUNCATE') => self::truncate($s),
            default => null,
        };
        if ($statement !== null) {
            $s->finish();
            return $statement;
        }
        if (!$tokens->isWord('CREATE', 'ALTER', 'DROP')) {
            return null;
        }
        return self::view(clone $tokens);
    }

    private static function view(TokenStream $s): ?DdlStatementInterface
    {
        $action = strtoupper($s->next());
        self::objectPrefix($s);
        if (!$s->take('VIEW')) {
            return null;
        }
        if ($action === 'DROP') {
            $s->ifExists();
            $names = [];
            do {
                $names[] = $s->tableName();
            } while ($s->take(','));
            $s->takeAny('RESTRICT', 'CASCADE');
            $s->finish();
            return new ViewNames($names, true);
        }
        $name = $s->tableName();
        if ($s->peek() === '(') {
            $s->skipGroup();
        }
        // 定义体可能包含子查询、函数和字符串，均不影响视图名称。
        $s->expect('AS');
        return $action === 'CREATE' ? new ViewNames([$name]) : new SkippedStatement();
    }

    /** @internal 视图、存储程序等顶层对象共用的可选前缀。 */
    public static function objectPrefix(TokenStream $s): void
    {
        if ($s->take('OR')) {
            $s->expect('REPLACE');
        }
        if ($s->take('ALGORITHM')) {
            $s->expect('=');
            $s->identifier();
        }
        if ($s->take('DEFINER')) {
            $s->expect('=');
            $s->value();
            if ($s->take('@')) {
                $s->value();
            } elseif ($s->take('(')) {
                $s->expect(')');
            }
        }
        if ($s->take('SQL')) {
            $s->expect('SECURITY');
            if (!$s->takeAny('DEFINER', 'INVOKER')) {
                throw $s->error('无法识别 SQL SECURITY');
            }
        }
    }

    private static function create(TokenStream $s): ?DdlStatementInterface
    {
        if ($s->takeAny('DATABASE', 'SCHEMA')) {
            $optional = $s->ifExists(true);
            return new CreateDatabase($s->identifier(), SchemaOptions::database($s), $optional);
        }
        if (!$s->take('TABLE')) {
            return self::createIndex($s);
        }
        $optional = $s->ifExists(true);
        $table = $s->tableName();
        if ($s->starts('AS', 'SELECT') || $s->starts('SELECT')) {
            throw $s->error('查询建表缺少显式列定义，需使用 binlog 中的完整建表语句');
        }
        if ($s->take('LIKE')) {
            return new CreateTable($table, [], new TableOptions(), $optional, $s->tableName());
        }
        $body = $s->group();
        if ($body->take('LIKE')) {
            $like = $body->tableName();
            $body->finish();
            return new CreateTable($table, [], new TableOptions(), $optional, $like);
        }
        $options = SchemaOptions::table($s, true);
        if ($s->starts('PARTITION', 'BY')) {
            PartitionParser::layout($s);
        }
        return new CreateTable($table, TableDefinitionParser::definitions($body), $options, $optional);
    }

    private static function createIndex(TokenStream $s): ?AlterTable
    {
        if (!$s->isWord('INDEX') && !$s->starts('UNIQUE', 'INDEX')
            && !$s->starts('SPATIAL', 'INDEX') && !$s->starts('FULLTEXT', 'INDEX')) {
            return null;
        }
        $unique = $s->take('UNIQUE');
        $kind = match (true) {
            $s->take('SPATIAL') => IndexType::SPATIAL,
            $s->take('FULLTEXT') => IndexType::FULLTEXT,
            default => IndexType::BTREE,
        };
        $s->expect('INDEX');
        $name = $s->identifier();
        $algorithm = IndexParser::algorithm($s);
        $s->expect('ON');
        $table = $s->tableName();
        $index = IndexParser::parse($s, $name, $unique, $kind, $algorithm);
        return new AlterTable($table, [new AlterOperation(AlterOperationType::ADD_INDEX, $index)]);
    }

    private static function alter(TokenStream $s): ?DdlStatementInterface
    {
        if ($s->takeAny('DATABASE', 'SCHEMA')) {
            $database = SchemaOptions::startsDatabaseOption($s) ? null : $s->identifier();
            if ($s->peek() === null) {
                throw $s->error("无法修改数据库默认字符集：{$database}");
            }
            return new AlterDatabase($database, SchemaOptions::database($s));
        }
        if ($s->take('IGNORE')) {
            $s->expect('TABLE');
        } elseif (!$s->take('TABLE')) {
            return null;
        }
        return AlterTableParser::parse($s, $s->tableName());
    }

    private static function rename(TokenStream $s): ?RenameTable
    {
        if (!$s->takeAny('TABLE', 'TABLES')) {
            return null;
        }
        $pairs = [];
        do {
            $source = $s->tableName();
            $s->expect('TO');
            $pairs[] = [$source, $s->tableName()];
        } while ($s->take(','));
        return new RenameTable($pairs);
    }

    private static function drop(TokenStream $s): ?DdlStatementInterface
    {
        if ($s->takeAny('DATABASE', 'SCHEMA')) {
            $optional = $s->ifExists();
            return new DropDatabase($s->identifier(), $optional);
        }
        if ($s->take('INDEX')) {
            $index = $s->identifier();
            $s->expect('ON');
            $table = $s->tableName();
            IndexParser::options($s);
            return new AlterTable($table, [new AlterOperation(AlterOperationType::DROP_INDEX, $index)]);
        }
        if (!$s->take('TABLE')) {
            return null;
        }
        $optional = $s->ifExists();
        $tables = [];
        do {
            $tables[] = $s->tableName();
        } while ($s->take(','));
        $s->takeAny('RESTRICT', 'CASCADE');
        return new DropTable($tables, $optional);
    }

    private static function truncate(TokenStream $s): TruncateTable
    {
        $s->take('TABLE');
        return new TruncateTable($s->tableName());
    }
}
