<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\Statement\AlterDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\AlterOperation;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CreateDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\CreateTable;
use EasySwoole\MysqlCdc\Schema\Statement\DdlStatement;
use EasySwoole\MysqlCdc\Schema\Statement\DropDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\DropTable;
use EasySwoole\MysqlCdc\Schema\Statement\RenameTable;
use EasySwoole\MysqlCdc\Schema\Statement\SkippedStatement;
use EasySwoole\MysqlCdc\Schema\Statement\TableOptions;
use EasySwoole\MysqlCdc\Schema\Statement\TruncateTable;

/** 无状态入口。解析时保留未限定的库名，应用时才结合默认库解析。 */
final class DdlParser
{
    public static function parse(string $sql, ?int $serverVersion = null, string $sqlMode = ''): DdlStatement
    {
        return self::statement(Lexer::scan($sql, $serverVersion, $sqlMode));
    }

    /** QUERY 还会记录事务控制语句及存储程序。按顶层关键字识别对象，不能匹配过程体内的 DDL。 */
    public static function parseQuery(string $sql, ?int $serverVersion, string $sqlMode): ?DdlStatement
    {
        $s = Lexer::scan($sql, $serverVersion, $sqlMode, allowCompound: true);
        if ($s->isWord('INSERT', 'UPDATE', 'DELETE', 'REPLACE', 'LOAD', 'WITH', 'CALL')) {
            throw $s->error('不支持以语句形式记录的数据变更');
        }
        $head = clone $s;
        $ddl = match (true) {
            $head->take('CREATE') => $head->isWord('TABLE', 'DATABASE', 'SCHEMA', 'INDEX')
                || $head->starts('UNIQUE', 'INDEX') || $head->starts('SPATIAL', 'INDEX') || $head->starts('FULLTEXT', 'INDEX'),
            $head->take('ALTER') => $head->isWord('TABLE', 'DATABASE', 'SCHEMA', 'IGNORE'),
            $head->take('DROP') => $head->isWord('TABLE', 'DATABASE', 'SCHEMA', 'INDEX'),
            $head->take('RENAME') => $head->isWord('TABLE', 'TABLES'),
            default => $head->isWord('TRUNCATE'),
        };
        return $ddl ? self::statement($s) : null;
    }

    private static function statement(TokenStream $s): DdlStatement
    {
        $statement = match (true) {
            $s->peek() === null && $s->skippedVersion => new SkippedStatement(),
            $s->take('CREATE') => self::create($s),
            $s->take('ALTER') => self::alter($s),
            $s->take('RENAME') => self::rename($s),
            $s->take('DROP') => self::drop($s),
            $s->take('TRUNCATE') => self::truncate($s),
            default => throw $s->error('不支持的 DDL：' . $s->peek()),
        };
        $s->finish();
        return $statement;
    }

    private static function create(TokenStream $s): DdlStatement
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

    private static function createIndex(TokenStream $s): AlterTable
    {
        if (!$s->isWord('INDEX', 'UNIQUE', 'SPATIAL', 'FULLTEXT')) {
            throw $s->error('不支持的 CREATE 对象：' . $s->peek());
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

    private static function alter(TokenStream $s): DdlStatement
    {
        if ($s->takeAny('DATABASE', 'SCHEMA')) {
            $database = SchemaOptions::startsDatabaseOption($s) ? null : $s->identifier();
            if ($s->peek() === null) {
                throw $s->error("无法修改数据库默认字符集：{$database}");
            }
            return new AlterDatabase($database, SchemaOptions::database($s));
        }
        $s->take('IGNORE');
        if (!$s->take('TABLE')) {
            throw $s->error('不支持的 ALTER 对象：' . $s->peek());
        }
        return AlterTableParser::parse($s, $s->tableName());
    }

    private static function rename(TokenStream $s): RenameTable
    {
        if (!$s->take('TABLES')) {
            $s->expect('TABLE');
        }
        $pairs = [];
        do {
            $source = $s->tableName();
            $s->expect('TO');
            $pairs[] = [$source, $s->tableName()];
        } while ($s->take(','));
        return new RenameTable($pairs);
    }

    private static function drop(TokenStream $s): DdlStatement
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
            throw $s->error('不支持的 DROP 对象：' . $s->peek());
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
