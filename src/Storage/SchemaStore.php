<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use PDO;
use PDOStatement;

/** @internal 只操作调用方事务内的表定义和结构头，不管理连接、位点或提交。 */
final class SchemaStore
{
    private const SCHEMA_VERSION = 12;
    private const JSON = JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE;

    public static function create(PDO $db): void
    {
        $db->exec('CREATE TABLE cdc_schema (
            table_name TEXT PRIMARY KEY NOT NULL,
            definition TEXT NOT NULL
        )');
    }

    /** @return array{array,array,int} 正式库从空集合加载，跳转仅在旧断点上覆盖变化的名称。 */
    public static function load(string $header, iterable $rows, ?Checkpoint $base = null): array
    {
        $schema = json_decode($header, true, 512, JSON_THROW_ON_ERROR);
        if (($schema['version'] ?? null) !== self::SCHEMA_VERSION
            || !isset($schema['tables'], $schema['metadata'], $schema['lowerCaseTableNames'])) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点结构不完整或格式不支持');
        }
        $tables = $base?->tables ?? [];
        $metadata = $schema['metadata'];
        $metadata['tables'] = $base?->schemaMetadata['tables'] ?? [];
        foreach ($rows as $table) {
            $name = $table['table_name'];
            if ($base !== null && $table['definition'] === null) {
                unset($tables[$name], $metadata['tables'][$name]);
                continue;
            }
            $definition = json_decode($table['definition'], true, 512, JSON_THROW_ON_ERROR);
            if (!isset($definition['columns'], $definition['metadata'])) {
                throw new CheckpointException(CheckpointError::INVALID_SCHEMA, "断点缺少表结构：{$name}");
            }
            $tables[$name] = $definition['columns'];
            $metadata['tables'][$name] = $definition['metadata'];
        }
        if ($schema['tables'] !== count($tables)) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点表数量不一致');
        }
        return [$tables, $metadata, $schema['lowerCaseTableNames']];
    }

    /** 初始化和刷新共用完整快照写入。 */
    public static function replace(PDO $db, Checkpoint $checkpoint): string
    {
        $db->exec('DELETE FROM cdc_schema');
        $metadata = $checkpoint->schemaMetadata;
        $write = self::tableWriter($db);
        foreach ($checkpoint->tables as $name => $columns) {
            self::saveTable($write, (string) $name, $columns, $metadata['tables'][$name]);
        }
        unset($metadata['tables']);
        return self::header(['lowerCaseTableNames' => $checkpoint->lowerCaseTableNames,
            'tables' => count($checkpoint->tables), 'metadata' => $metadata]);
    }

    /** @param list<Event> $events 按序写基表；纯视图变化只更新结构头。 */
    public static function apply(PDO $db, array $events, ?array $header, ?SeekWorkspace $workspace): ?string
    {
        $write = $delete = null;
        foreach ($events as $event) {
            foreach ($event->getSchemaChanges() as $change) {
                if (!$change->hasStructureChange()) {
                    continue;
                }
                // 同组内的多表改名和删库复用语句，回滚后不会沿用已撤销的工作表。
                $write ??= $workspace?->tableWriter() ?? self::tableWriter($db);
                if ($change->beforeTable !== null && $change->beforeTable !== $change->afterTable) {
                    if ($workspace !== null) {
                        $write->execute([$change->beforeTable, null]);
                    } else {
                        $delete ??= $db->prepare('DELETE FROM main.cdc_schema WHERE table_name = ?');
                        $delete->execute([$change->beforeTable]);
                    }
                }
                if ($change->afterSchema !== null) {
                    self::saveTable($write, $change->afterTable, ...SnapshotCodec::encodeTable($change->afterSchema));
                }
            }
        }
        return $header === null ? null : self::header($header);
    }

    private static function header(array $header): string
    {
        return json_encode(['version' => self::SCHEMA_VERSION] + $header, self::JSON);
    }

    private static function tableWriter(PDO $db): PDOStatement
    {
        return $db->prepare('INSERT INTO main.cdc_schema (table_name, definition) VALUES (?, ?)
            ON CONFLICT(table_name) DO UPDATE SET definition = excluded.definition');
    }

    private static function saveTable(PDOStatement $write, string $name, array $columns, array $metadata): void
    {
        $write->execute([$name, json_encode(['columns' => $columns, 'metadata' => $metadata], self::JSON)]);
    }
}
