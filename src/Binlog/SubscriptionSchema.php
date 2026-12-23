<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\Query;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Event as ChangeEvent;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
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

    private readonly array $included;
    private readonly array $excluded;

    public function __construct(
        StartupSnapshot $snapshot, private readonly bool $checkCascades = false,
        array $tables = [], array $excludeTables = [],
    ) {
        $checkpoint = $snapshot->checkpoint;
        $this->repository = $snapshot->repository();
        $this->context = new SchemaContext($checkpoint->database, $checkpoint->lowerCaseTableNames === 1);
        $this->included = array_fill_keys(array_map($this->context->normalize(...), $tables), true);
        $this->excluded = array_fill_keys(array_map($this->context->normalize(...), $excludeTables), true);
    }

    public function table(TableMap $map): ?Table
    {
        if (!$this->subscribed($map->database)) {
            return null;
        }
        // 只在 TABLE_MAP 选择行。未选表仍可参与 LIKE、改名和分区交换。
        $name = $this->context->normalize($map->table);
        if (isset($this->excluded[$name]) || ($this->included && !isset($this->included[$name]))) {
            return null;
        }
        return $this->repository->getTable($map->database, $map->table);
    }

    public function apply(Query $query, ?int $version, int $timestamp): ChangeEvent|QueryKind|XaCommand
    {
        $statement = QueryClassifier::classify($query, $version);
        if ($statement === QueryKind::MAINTENANCE) {
            if ($this->subscribed('mysql')) {
                throw new SchemaException('无法判断 QUERY 对订阅的影响：系统库运维语句');
            }
            return QueryKind::IGNORED;
        }
        if (!$statement instanceof DdlStatement) {
            return $statement;
        }
        // 非 UTF-8 的显式库名无法可靠地与快照比较，不能据此过滤。
        $foreignEncoding = preg_match('/[\x80-\xff]/', $query->sql) && !self::utf8($query->clientCharset);
        // 先确定原语句的对象。删库只剩一张表、跨库多表操作过滤后只剩一项，仍不是单表 DDL。
        $singleTable = $statement->isSingleTable();
        $statement = $this->scope($statement, $query->database, $foreignEncoding);
        if ($statement === null) {
            return QueryKind::FILTERED;
        }
        if ($foreignEncoding) {
            throw new SchemaException('非 ASCII 的 DDL 需要 UTF-8 客户端字符集');
        }
        if ($this->checkCascades && ($statement instanceof CreateTable || $statement instanceof AlterTable)) {
            foreach ($statement->operations as $operation) {
                if ($operation->type === AlterOperationType::ADD_FOREIGN_KEY && $operation->subject->cascading) {
                    throw new SchemaException("级联外键可能缺少行事件：{$statement->table->name}");
                }
            }
        }
        $db = $this->context->normalize($this->context->database);
        if ($statement instanceof AlterTable && $statement->exchange !== null) {
            // 交换不改列定义，但订阅必须能提供双方在当前位点的历史结构。
            $this->repository->getTable($db, $statement->exchange->table->name);
        }
        $changes = $this->repository->applyStatement($query->database, $statement);
        return ChangeEvent::ddl($db, $query->sql, $timestamp, $changes,
            $this->repository->databaseCollation($db), $singleTable, DdlOperations::from($statement, $this->context));
    }

    /** 指定位点重建时仅判断是否涉及订阅库，不能把历史 DDL 应用到当前结构上。 */
    public function affectsStructure(Query $query, ?int $version): bool
    {
        $statement = QueryClassifier::classify($query, $version);
        if (!$statement instanceof DdlStatement) {
            return $statement === QueryKind::MAINTENANCE && $this->subscribed('mysql');
        }
        $foreignEncoding = preg_match('/[\x80-\xff]/', $query->sql) && !self::utf8($query->clientCharset);
        return $this->scope($statement, $query->database, $foreignEncoding) !== null;
    }

    /** MySQL 8 的 Q_CHARSET_CODE 记录的是客户端排序规则编号。 */
    private static function utf8(?int $id): bool
    {
        return in_array($id, [33, 45, 46, 76, 83, 223], true)
            || ($id >= 192 && $id <= 215) || ($id >= 224 && $id <= 247) || ($id >= 255 && $id <= 323);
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
