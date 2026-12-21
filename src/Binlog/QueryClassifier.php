<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\Query;
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\Schema\Parser\Lexer;
use EasySwoole\MysqlCdc\Schema\Parser\TokenStream;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\DdlStatement;

/** @internal 只识别语义。是否属于订阅范围、事务能否结束由各自的状态决定。 */
final class QueryClassifier
{
    public static function transactionControl(string $sql): ?QueryKind
    {
        return match ($sql) {
            'BEGIN' => QueryKind::BEGIN,
            'COMMIT' => QueryKind::COMMIT,
            'ROLLBACK' => QueryKind::ROLLBACK,
            default => null,
        };
    }

    public static function classify(Query $query, ?int $version): QueryKind|XaCommand|DdlStatement
    {
        if ($query->errorCode !== 0) {
            throw new SchemaException("QUERY 带有源端错误码 {$query->errorCode}");
        }
        $sql = trim($query->sql, " \t\r\n;");
        // 最长的普通控制语句是 ROLLBACK，避免将整条 DDL 转为大写。
        $control = strlen($sql) <= 8 ? self::transactionControl(strtoupper($sql)) : null;
        if ($control !== null) {
            return $control;
        }
        if (preg_match('/^XA\s/i', $sql)) {
            return XaCommand::parse($sql);
        }
        if (preg_match('/^(?:SAVEPOINT|RELEASE\s+SAVEPOINT|ROLLBACK(?:\s+WORK)?\s+TO(?:\s+SAVEPOINT)?)\s+\S/i', $sql)) {
            return QueryKind::SAVEPOINT;
        }
        $s = Lexer::scan($query->sql, $version, self::mode($query->sqlMode), allowCompound: true);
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
        if ($ddl) {
            return DdlParser::parseTokens($s);
        }
        if (self::maintenance(clone $s)) {
            return QueryKind::MAINTENANCE;
        }
        if (($s->peek() === null && $s->skippedVersion) || self::unrelatedObject(clone $s)) {
            return QueryKind::IGNORED;
        }
        throw $s->error('无法判断 QUERY 对订阅的影响：' . $s->peek());
    }

    /** 仅识别不改变业务库行和列定义的运维语句。组合 FLUSH 需要逐项判断。 */
    private static function maintenance(TokenStream $s): bool
    {
        if ($s->take('FLUSH')) {
            $tables = $s->takeAny('TABLE', 'TABLES');
            if ($tables && $s->peek() === null) {
                return true;
            }
            do {
                if ($tables) {
                    $s->tableName();
                } elseif (!$s->takeAny('PRIVILEGES', 'HOSTS', 'STATUS', 'USER_RESOURCES')) {
                    return false;
                }
            } while ($s->take(','));
            return $s->peek() === null;
        }
        return match (true) {
            $s->take('CREATE') => $s->isWord('USER', 'ROLE') || $s->starts('AGGREGATE', 'FUNCTION'),
            $s->take('DROP') => $s->isWord('USER', 'ROLE'),
            $s->takeAny('ALTER', 'RENAME') => $s->isWord('USER'),
            $s->takeAny('ANALYZE', 'OPTIMIZE') => $s->isWord('TABLE'),
            default => $s->isWord('GRANT', 'REVOKE') || $s->starts('SET', 'DEFAULT', 'ROLE'),
        };
    }

    /** 只识别顶层对象，避免把存储程序正文或视图定义中的关键字当成表操作。 */
    private static function unrelatedObject(TokenStream $s): bool
    {
        if (!$s->takeAny('CREATE', 'ALTER', 'DROP')) {
            return false;
        }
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
                return false;
            }
        }
        return $s->isWord('VIEW', 'PROCEDURE', 'FUNCTION', 'TRIGGER', 'EVENT')
            || $s->starts('SPATIAL', 'REFERENCE', 'SYSTEM');
    }

    private static function mode(int|string|null $flags): string
    {
        if (is_string($flags)) {
            throw new SchemaException('SQL_MODE 超出支持范围');
        }
        $modes = [];
        $supported = [1 => 'REAL_AS_FLOAT', 4 => 'ANSI_QUOTES', 0x40000 => 'ANSI', 0x100000 => 'NO_BACKSLASH_ESCAPES'];
        foreach ($supported as $bit => $name) {
            if (($flags ?? 0) & $bit) {
                $modes[] = $name;
            }
        }
        return implode(',', $modes);
    }
}
