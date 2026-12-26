<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;
use EasySwoole\MysqlCdc\DdlOperation;
use EasySwoole\MysqlCdc\DdlOperationType as Type;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType as Op;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\Statement\{AlterDatabase, AlterTable, CreateDatabase, CreateTable,
    DropDatabase, DropTable, RenameTable, TruncateTable};

/** @internal 订阅范围已裁剪，操作对象不保留解析器节点。 */
final class DdlOperations
{
    /** @return list<DdlOperation> */
    public static function from(DdlStatementInterface $ddl, SchemaContext $context, array $changes): array
    {
        $db = $context->normalize($context->database);
        $name = $context->normalize(...);
        $result = [];
        if ($ddl instanceof DropTable) {
            foreach ($ddl->tables as $table) {
                $result[] = new DdlOperation(Type::DROP_TABLE, $db, $name($table->name));
            }
        } elseif ($ddl instanceof RenameTable) {
            // 同一语句可以同时改名视图和基表，演进结果已按顺序筛出基表。
            foreach ($changes as $change) {
                $result[] = new DdlOperation(Type::RENAME_TABLE, $db, $change->beforeTable, $db, $change->afterTable);
            }
        } elseif ($ddl instanceof AlterTable) {
            $table = $name($ddl->table->name);
            foreach ($ddl->operations as $operation) {
                $subject = $operation->subject;
                $result[] = match ($operation->type) {
                    Op::ADD_COLUMN => new DdlOperation(Type::ADD_COLUMN, $db, $table, column: $subject->name),
                    Op::DROP_COLUMN => new DdlOperation(Type::DROP_COLUMN, $db, $table, column: $subject),
                    Op::MODIFY_COLUMN => new DdlOperation(Type::MODIFY_COLUMN, $db, $table, column: $subject->name),
                    Op::CHANGE_COLUMN => new DdlOperation(Type::CHANGE_COLUMN, $db, $table,
                        column: $operation->originalName, newColumn: $subject->name),
                    Op::RENAME_COLUMN => new DdlOperation(Type::RENAME_COLUMN, $db, $table,
                        column: $operation->originalName, newColumn: $subject),
                    Op::RENAME_TABLE => new DdlOperation(Type::RENAME_TABLE, $db, $table, $db, $name($subject->name)),
                    default => new DdlOperation(Type::ALTER_TABLE, $db, $table),
                };
            }
            if ($exchange = $ddl->exchange) {
                $result[] = new DdlOperation(Type::EXCHANGE_PARTITION, $db, $table, partitions: [$exchange->partition],
                    exchangeDatabase: $db, exchangeTable: $name($exchange->table->name));
            }
            if ($action = $ddl->maintenance) {
                $type = match ($action->action) {
                    'DROP' => Type::DROP_PARTITION,
                    'TRUNCATE' => Type::TRUNCATE_PARTITION,
                    'REORGANIZE' => Type::REORGANIZE_PARTITION,
                    'COALESCE' => Type::COALESCE_PARTITION,
                    'DISCARD' => Type::DISCARD_TABLESPACE,
                    'IMPORT' => Type::IMPORT_TABLESPACE,
                    default => Type::ALTER_TABLE,
                };
                $result[] = new DdlOperation($type, $db, $table, partitions: $action->names,
                    allPartitions: $action->all, partitionCount: $action->count);
            }
            if (!$result) {
                $result[] = new DdlOperation(Type::ALTER_TABLE, $db, $table);
            }
        } else {
            $type = match (true) {
                $ddl instanceof CreateDatabase => Type::CREATE_DATABASE,
                $ddl instanceof DropDatabase => Type::DROP_DATABASE,
                $ddl instanceof AlterDatabase => Type::ALTER_DATABASE,
                $ddl instanceof CreateTable => Type::CREATE_TABLE,
                $ddl instanceof TruncateTable => Type::TRUNCATE_TABLE,
            };
            $result[] = new DdlOperation($type, $db, isset($ddl->table) ? $name($ddl->table->name) : null);
        }
        return $result;
    }
}
