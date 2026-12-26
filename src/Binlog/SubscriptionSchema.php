<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;
use EasySwoole\MysqlCdc\Binlog\Data\Query;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Binlog\Transaction\XaCommand;
use EasySwoole\MysqlCdc\Event as ChangeEvent;
use EasySwoole\MysqlCdc\Schema\DdlDefaults;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CreateTable;
use EasySwoole\MysqlCdc\Schema\Table;
use EasySwoole\MysqlCdc\StartupSnapshot;

/** @internal 快照只包含订阅库。以解析后的对象名界定范围，不能只看 QUERY 的默认库。 */
final class SubscriptionSchema
{
    private readonly SchemaRepository $repository;
    private readonly SchemaContext $context;
    private readonly DdlScope $scope;

    private readonly TableFilter $filter;

    public function __construct(
        StartupSnapshot $snapshot, private readonly bool $checkCascades = false,
        TableFilter $filter = new TableFilter(),
    ) {
        $checkpoint = $snapshot->checkpoint;
        $this->repository = $snapshot->repository();
        $this->context = new SchemaContext($checkpoint->database, $checkpoint->lowerCaseTableNames === 1);
        $this->scope = new DdlScope($this->context);
        $this->filter = $filter->normalized($this->context);
    }

    public function table(TableMap $map): ?Table
    {
        if (!$this->scope->subscribed($map->database)) {
            return null;
        }
        // 只在 TABLE_MAP 选择行。未选表仍可参与 LIKE、改名和分区交换。
        $name = $this->context->normalize($map->table);
        if (!$this->filter->accepts($name)) {
            return null;
        }
        return $this->repository->getTable($map->database, $map->table);
    }

    public function apply(Query $query, ?int $version, int $timestamp): ChangeEvent|QueryKind|XaCommand
    {
        $statement = QueryClassifier::classify($query, $version);
        if ($statement === QueryKind::MAINTENANCE) {
            if ($this->scope->subscribed('mysql')) {
                throw new SchemaException('无法判断 QUERY 对订阅的影响：系统库运维语句');
            }
            return QueryKind::IGNORED;
        }
        if (!$statement instanceof DdlStatementInterface) {
            return $statement;
        }
        // 先确定原语句的对象。删库只剩一张表、跨库多表操作过滤后只剩一项，仍不是单表 DDL。
        $singleTable = $statement->isSingleTable();
        $statement = $this->scope->filter($statement, $query);
        if ($statement === null) {
            return QueryKind::FILTERED;
        }
        $db = $this->context->normalize($this->context->database);
        if ($this->checkCascades && ($statement instanceof CreateTable || $statement instanceof AlterTable)) {
            $this->checkForeignKeys($db, $statement);
        }
        if ($statement instanceof AlterTable && $statement->exchange !== null) {
            // 交换不改列定义，但订阅必须能提供双方在当前位点的历史结构。
            $this->repository->getTable($db, $statement->exchange->table->name);
        }
        $defaults = new DdlDefaults(
            $query->utf8mb4Collation ?? 'utf8mb4_0900_ai_ci',
            $query->explicitDefaultsForTimestamp ?? true,
            $query->serverCollation,
        );
        $changes = $this->repository->applyStatement($query->database, $statement, $defaults);
        return ChangeEvent::ddl($db, $query->sql, $timestamp, $changes,
            $this->repository->databaseCollation($db), $singleTable, DdlOperations::from($statement, $this->context));
    }

    private function checkForeignKeys(string $db, CreateTable|AlterTable $statement): void
    {
        // 已有表的可选建表仍交付 DDL，但没有新增任何约束。
        if ($statement instanceof CreateTable && $statement->optional
            && $this->repository->hasTable($db, $statement->table->name)) {
            return;
        }
        foreach ($statement->operations as $operation) {
            if ($operation->type === AlterOperationType::ADD_FOREIGN_KEY && $operation->subject->cascading) {
                throw new SchemaException("级联外键可能缺少行事件：{$statement->table->name}");
            }
        }
    }
}
