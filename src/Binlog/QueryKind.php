<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

/** @internal 不产生订阅库 DDL 事件的 QUERY。无法判断语义的语句在解析阶段停止。 */
enum QueryKind
{
    case BEGIN;
    case COMMIT;
    case ROLLBACK;
    case SAVEPOINT;
    case XA;
    case FILTERED;
    case IGNORED;

    public static function control(string $sql): ?self
    {
        $sql = trim($sql, " \t\r\n;");
        return match (true) {
            strcasecmp($sql, 'BEGIN') === 0 => self::BEGIN,
            strcasecmp($sql, 'COMMIT') === 0 => self::COMMIT,
            strcasecmp($sql, 'ROLLBACK') === 0 => self::ROLLBACK,
            (bool) preg_match('/^XA\s/i', $sql) => self::XA,
            (bool) preg_match('/^(?:SAVEPOINT|RELEASE\s+SAVEPOINT|ROLLBACK(?:\s+WORK)?\s+TO(?:\s+SAVEPOINT)?)\s+\S/i', $sql)
                => self::SAVEPOINT,
            default => null,
        };
    }
}
