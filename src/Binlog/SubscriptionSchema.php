<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\Query;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Schema\Statement\AlterDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CreateDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\CreateTable;
use EasySwoole\MysqlCdc\Schema\Statement\DdlStatement;
use EasySwoole\MysqlCdc\Schema\Statement\DropDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\DropTable;
use EasySwoole\MysqlCdc\Schema\Statement\RenameTable;
use EasySwoole\MysqlCdc\Schema\Statement\TableName;
use EasySwoole\MysqlCdc\Schema\Statement\TruncateTable;
use EasySwoole\MysqlCdc\Schema\Table;

/** @internal 快照只包含订阅库。以解析后的对象名界定范围，不能只看 QUERY 的默认库。 */
final class SubscriptionSchema
{
    private readonly SchemaRepository $repository;
    private readonly SchemaContext $context;

    public function __construct(Checkpoint $checkpoint)
    {
        $this->repository = SchemaRepository::fromCheckpoint($checkpoint);
        $this->context = new SchemaContext($checkpoint->database, $checkpoint->lowerCaseTableNames === 1);
    }

    public function table(TableMap $map): ?Table
    {
        return $this->subscribed($map->database) ? $this->repository->getTable($map->database, $map->table) : null;
    }

    public function apply(Query $query, ?int $version): void
    {
        if ($query->errorCode !== 0) {
            throw new SchemaException("QUERY 带有源端错误码 {$query->errorCode}");
        }
        if ($query->sql === 'BEGIN' || $query->sql === 'COMMIT' || $query->sql === 'ROLLBACK') {
            return;
        }
        $statement = DdlParser::parseQuery($query->sql, $version, self::mode($query->sqlMode));
        if ($statement === null) {
            return;
        }
        // 表名、列名及枚举字面量需与快照使用相同的 UTF-8 编码。
        if (preg_match('/[\x80-\xff]/', $query->sql) && !self::utf8($query->clientCharset)) {
            throw new SchemaException('非 ASCII 的 DDL 需要 UTF-8 客户端字符集');
        }
        $statement = $this->scope($statement, $query->database);
        if ($statement !== null) {
            $this->repository->applyStatement($query->database, $statement);
        }
    }

    /** MySQL 8 的 Q_CHARSET_CODE 记录的是客户端排序规则编号。 */
    private static function utf8(?int $id): bool
    {
        return in_array($id, [33, 45, 46, 76, 83, 223], true)
            || ($id >= 192 && $id <= 215) || ($id >= 224 && $id <= 247) || ($id >= 255 && $id <= 323);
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

    private function subscribed(string $database): bool
    {
        if ($database === '') {
            throw new SchemaException('未指定默认数据库');
        }
        return $this->context->normalize($database) === $this->context->normalize($this->context->database);
    }

    private function scope(DdlStatement $ddl, string $default): ?DdlStatement
    {
        $inside = fn(TableName $name): bool => $this->subscribed($name->database ?? $default);
        if ($ddl instanceof CreateDatabase || $ddl instanceof AlterDatabase || $ddl instanceof DropDatabase) {
            return $this->subscribed($ddl->database ?? $default) ? $ddl : null;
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
            foreach ($ddl->operations as $operation) {
                if ($operation->type === AlterOperationType::RENAME_TABLE && $inside($ddl->table) !== $inside($operation->subject)) {
                    throw new SchemaException('不支持跨订阅库的 ALTER TABLE RENAME');
                }
            }
        }
        if ($ddl instanceof CreateTable || $ddl instanceof AlterTable || $ddl instanceof TruncateTable) {
            return $inside($ddl->table) ? $ddl : null;
        }
        throw new SchemaException('无法判定 DDL 订阅范围');
    }
}
