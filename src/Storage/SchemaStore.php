<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use PDO;

/** @internal 只操作调用方事务内的表定义和结构头，不管理连接、位点或提交。 */
final class SchemaStore
{
    private const SCHEMA_VERSION = 11;
    private const JSON = JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE;

    public static function create(PDO $db): void
    {
        $db->exec('CREATE TABLE cdc_schema (
            table_name TEXT PRIMARY KEY NOT NULL,
            definition TEXT NOT NULL
        )');
    }

    /** @return array{array,array,int} 有序列、元数据、大小写模式 */
    public static function load(PDO $db, string $header): array
    {
        $schema = json_decode($header, true, 512, JSON_THROW_ON_ERROR);
        if (($schema['version'] ?? null) !== self::SCHEMA_VERSION
            || !isset($schema['tables'], $schema['metadata'], $schema['lowerCaseTableNames'])) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点结构不完整或格式不支持');
        }
        $tables = [];
        $metadata = $schema['metadata'];
        $metadata['tables'] = [];
        foreach ($db->query('SELECT table_name, definition FROM cdc_schema ORDER BY rowid') as $table) {
            $name = $table['table_name'];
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
        foreach ($checkpoint->tables as $name => $columns) {
            self::saveTable($db, (string) $name, $columns, $metadata['tables'][$name]);
        }
        unset($metadata['tables']);
        return self::header($checkpoint->lowerCaseTableNames, count($checkpoint->tables), $metadata);
    }

    /** @param list<Event> $events 交付和确认 DDL 不一定需要写结构。 */
    public static function requiresWrite(array $events): bool
    {
        foreach ($events as $event) {
            $changes = $event->getSchemaChanges();
            // 库级 DDL 可能只改变默认排序规则或删除空库，仍须发布结构头。
            if (!$changes) {
                return true;
            }
            foreach ($changes as $change) {
                if ($change->hasStructureChange()) {
                    return true;
                }
            }
        }
        return false;
    }

    /** @param list<Event> $events 按日志顺序只写受影响的表。 */
    public static function apply(PDO $db, array $events, int $caseMode): ?string
    {
        $metadata = null;
        foreach ($events as $event) {
            self::applyDdl($db, $event);
            $metadata = $event->databaseCollation === null
                ? ['dropped' => true] : ['collation' => $event->databaseCollation];
        }
        if ($metadata !== null) {
            $count = (int) $db->query('SELECT COUNT(*) FROM cdc_schema')->fetchColumn();
            $metadata = self::header($caseMode, $count, $metadata);
        }
        return $metadata;
    }

    private static function header(int $mode, int $count, array $metadata): string
    {
        return json_encode(['version' => self::SCHEMA_VERSION, 'lowerCaseTableNames' => $mode,
            'tables' => $count, 'metadata' => $metadata], self::JSON);
    }

    private static function saveTable(PDO $db, string $name, array $columns, array $metadata): void
    {
        $db->prepare('INSERT INTO cdc_schema (table_name, definition) VALUES (?, ?)
            ON CONFLICT(table_name) DO UPDATE SET definition = excluded.definition')
            ->execute([$name, json_encode(['columns' => $columns, 'metadata' => $metadata], self::JSON)]);
    }

    private static function applyDdl(PDO $db, Event $event): void
    {
        foreach ($event->getSchemaChanges() as $change) {
            if (!$change->hasStructureChange()) {
                continue;
            }
            if ($change->beforeTable !== null && $change->beforeTable !== $change->afterTable) {
                $db->prepare('DELETE FROM cdc_schema WHERE table_name = ?')->execute([$change->beforeTable]);
            }
            $table = $change->afterSchema;
            if ($table !== null) {
                self::saveTable($db, $change->afterTable, ...SnapshotCodec::encodeTable($table));
            }
        }
    }
}
