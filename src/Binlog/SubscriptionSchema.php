<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\Query;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Event as ChangeEvent;
use EasySwoole\MysqlCdc\SchemaChange;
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
use EasySwoole\MysqlCdc\StartupSnapshot;

/** @internal 快照只包含订阅库。以解析后的对象名界定范围，不能只看 QUERY 的默认库。 */
final class SubscriptionSchema
{
    private readonly SchemaRepository $repository;
    private readonly SchemaContext $context;

    public function __construct(StartupSnapshot $snapshot)
    {
        $checkpoint = $snapshot->checkpoint;
        $this->repository = $snapshot->repository();
        $this->context = new SchemaContext($checkpoint->database, $checkpoint->lowerCaseTableNames === 1);
    }

    public function table(TableMap $map): ?Table
    {
        return $this->subscribed($map->database) ? $this->repository->getTable($map->database, $map->table) : null;
    }

    public function apply(Query $query, ?int $version, int $timestamp): ChangeEvent|QueryKind
    {
        if ($query->errorCode !== 0) {
            throw new SchemaException("QUERY 带有源端错误码 {$query->errorCode}");
        }
        $control = QueryKind::control($query->sql);
        if ($control !== null) {
            return $control;
        }
        $statement = DdlParser::parseQuery($query->sql, $version, self::mode($query->sqlMode),
            allowMaintenance: !$this->subscribed('mysql'));
        if ($statement === null) {
            return QueryKind::IGNORED;
        }
        // 非 UTF-8 的显式库名无法可靠地与快照比较，不能据此过滤。
        $foreignEncoding = preg_match('/[\x80-\xff]/', $query->sql) && !self::utf8($query->clientCharset);
        // 先确定原语句的对象。删库只剩一张表、跨库多表操作过滤后只剩一项，仍不是单表 DDL。
        $singleTable = match (true) {
            $statement instanceof CreateTable, $statement instanceof TruncateTable => true,
            $statement instanceof AlterTable => $statement->exchange === null,
            $statement instanceof DropTable => count($statement->tables) === 1,
            $statement instanceof RenameTable => count($statement->pairs) === 1,
            default => false,
        };
        $statement = $this->scope($statement, $query->database, $foreignEncoding);
        if ($statement === null) {
            return QueryKind::FILTERED;
        }
        if ($foreignEncoding) {
            throw new SchemaException('非 ASCII 的 DDL 需要 UTF-8 客户端字符集');
        }
        $db = $this->context->normalize($this->context->database);
        if ($statement instanceof AlterTable && $statement->exchange !== null) {
            // 交换不改列定义，但订阅必须能提供双方在当前位点的历史结构。
            $this->repository->getTable($db, $statement->exchange->table->name);
        }
        $before = $this->repository->tables($db);
        $this->repository->applyStatement($query->database, $statement);
        $changes = $this->changes($db, $statement, $before, $this->repository->tables($db));
        return ChangeEvent::ddl($db, $query->sql, $timestamp, $changes,
            $this->repository->databaseCollation($db), $singleTable);
    }

    /** 以语句中的表名配对，避免对同结构的表做内容比较或猜测改名关系。 */
    private function changes(string $db, DdlStatement $ddl, array $before, array $after): array
    {
        $name = fn(TableName $table): string => $this->context->normalize($table->name);
        $changes = [];
        if ($ddl instanceof RenameTable) {
            // 同一个表可以在连续的改名对中经过中间名称。
            foreach ($ddl->pairs as [$from, $to]) {
                $old = $name($from);
                $new = $name($to);
                $table = $before[$old];
                $changes[] = new SchemaChange($db, $old, $table, $db, $new, $table);
                unset($before[$old]);
                $before[$new] = $table;
            }
        } elseif ($ddl instanceof DropTable || $ddl instanceof DropDatabase) {
            $names = $ddl instanceof DropTable ? array_map($name, $ddl->tables) : array_keys($before);
            foreach ($names as $old) {
                $changes[] = new SchemaChange($db, (string) $old, $before[$old] ?? null, null, null, null);
            }
        } elseif ($ddl instanceof CreateTable || $ddl instanceof AlterTable || $ddl instanceof TruncateTable) {
            $old = $new = $name($ddl->table);
            if ($ddl instanceof AlterTable) {
                foreach ($ddl->operations as $operation) {
                    if ($operation->type === AlterOperationType::RENAME_TABLE) {
                        $new = $name($operation->subject);
                    }
                }
            }
            $exchange = $ddl instanceof AlterTable ? $ddl->exchange : null;
            $exists = isset($before[$old]);
            $changes[] = new SchemaChange($exists ? $db : null, $exists ? $old : null, $before[$old] ?? null,
                $db, $new, $after[$new] ?? null, $exchange?->partition);
            if ($exchange !== null) {
                $other = $name($exchange->table);
                $changes[] = new SchemaChange($db, $other, $before[$other], $db, $other, $after[$other]);
            }
        }
        return $changes;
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

    private function scope(DdlStatement $ddl, string $default, bool $foreignEncoding): ?DdlStatement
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
            foreach ($ddl->operations as $operation) {
                if ($operation->type === AlterOperationType::RENAME_TABLE && $inside($ddl->table) !== $inside($operation->subject)) {
                    throw new SchemaException('不支持跨订阅库的 ALTER TABLE RENAME');
                }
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
