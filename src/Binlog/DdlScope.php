<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;
use EasySwoole\MysqlCdc\Binlog\Data\Query;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CreateDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\CreateTable;
use EasySwoole\MysqlCdc\Schema\Statement\DropDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\DropTable;
use EasySwoole\MysqlCdc\Schema\Statement\RenameTable;
use EasySwoole\MysqlCdc\Schema\Statement\TableName;
use EasySwoole\MysqlCdc\Schema\Statement\TruncateTable;
use EasySwoole\MysqlCdc\Schema\Statement\ViewNames;

/** @internal 仅根据对象名及语句上下文判断订阅范围，无需加载历史表定义。 */
final class DdlScope
{
    public function __construct(private readonly SchemaContext $context)
    {
    }

    public function affectsStructure(Query $query, ?int $version): bool
    {
        $statement = QueryClassifier::classify($query, $version);
        if (!$statement instanceof DdlStatementInterface) {
            return $statement === QueryKind::MAINTENANCE && $this->subscribed('mysql');
        }
        return $this->filter($statement, $query) !== null;
    }

    public function filter(DdlStatementInterface $ddl, Query $query): ?DdlStatementInterface
    {
        $foreignEncoding = preg_match('/[\x80-\xff]/', $query->sql) && !self::utf8($query->clientCharset);
        $statement = $this->scope($ddl, $query->database, $foreignEncoding);
        if ($statement !== null && $foreignEncoding) {
            throw new SchemaException('非 ASCII 的 DDL 需要 UTF-8 客户端字符集');
        }
        return $statement;
    }

    /** MySQL 8 的 Q_CHARSET_CODE 记录的是客户端排序规则编号。 */
    private static function utf8(?int $id): bool
    {
        return in_array($id, [33, 45, 46, 76, 83, 223], true)
            || ($id >= 192 && $id <= 215) || ($id >= 224 && $id <= 247) || ($id >= 255 && $id <= 323);
    }

    public function subscribed(string $database): bool
    {
        if ($database === '') {
            throw new SchemaException('未指定默认数据库');
        }
        return $this->context->normalize($database) === $this->context->normalize($this->context->database);
    }

    private function scope(DdlStatementInterface $ddl, string $default, bool $foreignEncoding): ?DdlStatementInterface
    {
        $matches = function (?string $database) use ($default, $foreignEncoding): bool {
            $database ??= $default;
            if ($foreignEncoding && preg_match('/[\x80-\xff]/', $database)) {
                throw new SchemaException('非 ASCII 库名需要 UTF-8 客户端字符集');
            }
            return $this->subscribed($database);
        };
        $inside = fn(TableName $name): bool => $matches($name->database);
        if ($ddl instanceof CreateDatabase || $ddl instanceof AlterDatabase || $ddl instanceof DropDatabase) {
            return $matches($ddl->database) ? $ddl : null;
        }
        if ($ddl instanceof ViewNames) {
            $names = array_values(array_filter($ddl->names, $inside));
            return $names ? new ViewNames($names, $ddl->drop) : null;
        }
        if ($ddl instanceof DropTable) {
            $tables = array_values(array_filter($ddl->tables, $inside));
            return $tables ? new DropTable($tables, $ddl->optional) : null;
        }
        if ($ddl instanceof RenameTable) {
            $pairs = [];
            foreach ($ddl->pairs as [$from, $to]) {
                if ($inside($from) !== $inside($to)) {
                    throw new SchemaException('不支持跨订阅库的 RENAME TABLE');
                }
                if ($inside($from)) {
                    $pairs[] = [$from, $to];
                }
            }
            return $pairs ? new RenameTable($pairs) : null;
        }
        if ($ddl instanceof AlterTable) {
            if ($ddl->exchange !== null && $inside($ddl->table) !== $inside($ddl->exchange->table)) {
                throw new SchemaException('不支持跨订阅库的 EXCHANGE PARTITION');
            }
            $target = $ddl->renameTarget();
            if ($target !== null && $inside($ddl->table) !== $inside($target)) {
                throw new SchemaException('不支持跨订阅库的 ALTER TABLE RENAME');
            }
        }
        if ($ddl instanceof CreateTable && $ddl->like !== null && $inside($ddl->table) && !$inside($ddl->like)) {
            throw new SchemaException('不支持跨订阅库的 CREATE TABLE LIKE，缺少源表历史结构');
        }
        if ($ddl instanceof CreateTable || $ddl instanceof AlterTable || $ddl instanceof TruncateTable) {
            return $inside($ddl->table) ? $ddl : null;
        }
        throw new SchemaException('无法判定 DDL 订阅范围');
    }
}
