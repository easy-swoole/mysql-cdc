<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use PDOException;

/** @internal 一个 SQLite 文件对应一个订阅。写操作由调用方持有订阅锁。 */
final class CheckpointStore
{
    private const SCHEMA_VERSION = 5;
    private const JSON = JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE;
    private ?PDO $writer = null;
    public readonly string $path;

    public function __construct(string $path)
    {
        if ($path === '' || $path === ':memory:' || str_starts_with($path, 'file:')) {
            throw new \InvalidArgumentException('sqlitePath 需要指定本地持久化文件路径');
        }
        // 使软链接与目标文件使用同一把锁，新文件也使用绝对路径。
        $directory = realpath(dirname($path));
        if ($directory === false || is_dir($path) || (is_link($path) && !is_file($path))) {
            throw new CheckpointException(CheckpointError::STORAGE_ERROR, "无效的断点文件路径：{$path}");
        }
        $this->path = realpath($path) ?: $directory . DIRECTORY_SEPARATOR . basename($path);
    }

    public function close(): void
    {
        $this->writer = null;
    }

    private function open(bool $readOnly): PDO
    {
        $options = [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION, PDO::ATTR_TIMEOUT => 1];
        if ($readOnly) {
            if (PHP_VERSION_ID >= 80400) {
                $options[\Pdo\Sqlite::ATTR_OPEN_FLAGS] = \Pdo\Sqlite::OPEN_READONLY;
            } else {
                $options[PDO::SQLITE_ATTR_OPEN_FLAGS] = PDO::SQLITE_OPEN_READONLY;
            }
        }
        $db = new PDO('sqlite:' . $this->path, null, null, $options);
        if (!$readOnly) {
            if ($db->query('PRAGMA journal_mode=WAL')->fetchColumn() !== 'wal') {
                throw new CheckpointException(CheckpointError::STORAGE_ERROR, '断点文件无法启用 WAL');
            }
            $db->exec('PRAGMA synchronous=FULL');
            XaStore::create($db);
        }
        return $db;
    }

    public function pendingXa(): array
    {
        if (!is_file($this->path)) {
            return [];
        }
        try {
            $db = $this->open(true);
            return self::hasTable($db, 'cdc_xa_transaction') ? XaStore::pending($db) : [];
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
    }

    public function load(): ?Checkpoint
    {
        if (!is_file($this->path)) {
            return null;
        }
        try {
            $db = $this->open(true);
            // 两次 SELECT 共享一个读快照，避免并发确认时组合出两个版本。
            $db->beginTransaction();
            if (!self::hasTable($db, 'cdc_checkpoint')) {
                return null;
            }
            $row = $db->query('SELECT * FROM cdc_checkpoint WHERE id = 1')->fetch(PDO::FETCH_ASSOC);
            if ($row === false) {
                return null;
            }
            $schema = json_decode($row['schema_json'], true, 512, JSON_THROW_ON_ERROR);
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
            $db->commit();
            if ($schema['tables'] !== count($tables)) {
                throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点表数量不一致');
            }
            $checkpoint = new Checkpoint(
                $row['server_uuid'], $row['db_name'], $row['binlog_file'], $row['binlog_position'],
                $tables, $metadata, $schema['lowerCaseTableNames'],
                $row['created_at'], $row['updated_at'], $row['event_timestamp'], $row['history_digest'] ?? null,
            );
        } catch (PDOException $error) {
            throw $this->storageError($error);
        } catch (\InvalidArgumentException $error) {
            throw new CheckpointException(CheckpointError::INVALID_POSITION, $error->getMessage(), $error);
        } catch (\JsonException | \TypeError $error) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '无法解析断点结构', $error);
        }
        $this->validate($checkpoint);
        return $checkpoint;
    }

    /** 清空订阅时不依赖原有快照可解析，也不删除数据库或锁文件。 */
    public function clear(): void
    {
        if (!is_file($this->path)) {
            return;
        }
        $this->write(static function (PDO $db): void {
            foreach (['cdc_xa_transaction', 'cdc_schema', 'cdc_checkpoint'] as $name) {
                if (self::hasTable($db, $name)) {
                    $db->exec("DELETE FROM {$name}");
                }
            }
        });
    }

    private static function hasTable(PDO $db, string $name): bool
    {
        $statement = $db->prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?");
        $statement->execute([$name]);
        return (bool) $statement->fetchColumn();
    }

    /** 首次采集禁止覆盖。重置时原子替换所有表及位点。 */
    public function initialize(Checkpoint $checkpoint, bool $replace = false): void
    {
        $this->validate($checkpoint);
        $this->write(function (PDO $db) use ($checkpoint, $replace): void {
            $db->exec('CREATE TABLE IF NOT EXISTS cdc_checkpoint (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                server_uuid TEXT NOT NULL,
                db_name TEXT NOT NULL,
                binlog_file TEXT NOT NULL,
                binlog_position INTEGER NOT NULL,
                schema_json TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                event_timestamp INTEGER,
                history_digest TEXT
            )');
            // 仅首次建立或明确重置时建列，旧版本断点不能凭当前日志补造历史摘要。
            if (!in_array('history_digest', $db->query('PRAGMA table_info(cdc_checkpoint)')->fetchAll(PDO::FETCH_COLUMN, 1), true)) {
                $db->exec('ALTER TABLE cdc_checkpoint ADD COLUMN history_digest TEXT');
            }
            $db->exec('CREATE TABLE IF NOT EXISTS cdc_schema (
                table_name TEXT PRIMARY KEY NOT NULL,
                definition TEXT NOT NULL
            )');
            $insert = $replace ? 'INSERT OR REPLACE' : 'INSERT';
            $statement = $db->prepare("{$insert} INTO cdc_checkpoint
                (id, server_uuid, db_name, binlog_file, binlog_position, schema_json, created_at, updated_at, event_timestamp, history_digest)
                VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
            $metadata = $checkpoint->schemaMetadata;
            unset($metadata['tables']);
            $statement->execute([
                $checkpoint->serverUuid, $checkpoint->database, $checkpoint->file, $checkpoint->position,
                self::header($checkpoint->lowerCaseTableNames, count($checkpoint->tables), $metadata),
                $checkpoint->createdAt, $checkpoint->updatedAt, $checkpoint->eventTimestamp, $checkpoint->historyDigest,
            ]);
            $db->exec('DELETE FROM cdc_xa_transaction');
            $db->exec('DELETE FROM cdc_schema');
            foreach ($checkpoint->tables as $name => $columns) {
                self::saveTable($db, (string) $name, $columns, $checkpoint->schemaMetadata['tables'][$name]);
            }
        });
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
            if ($change->beforeTable !== null && $change->beforeTable !== $change->afterTable) {
                $db->prepare('DELETE FROM cdc_schema WHERE table_name = ?')->execute([$change->beforeTable]);
            }
            $table = $change->afterSchema;
            if ($table !== null && ($change->beforeSchema !== $table || $change->beforeTable !== $change->afterTable)) {
                self::saveTable($db, $change->afterTable, $table->getColumns(), SnapshotCodec::encodeMetadata($table));
            }
        }
    }

    /** 在回调之前取出准备段，回调期间不持有 SQLite 写事务。 */
    public function restoreXa(Transaction $end): Transaction
    {
        try {
            $db = $this->writer ??= $this->open(false);
            return XaStore::restore($db, $end);
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
    }

    /** 回调成功后调用。DML 只写位点，DDL 与受影响的表在同一事务内提交。 */
    public function advance(Transaction $transaction, string $file, int $position, int $caseMode, string $digest): void
    {
        $this->write(function (PDO $db) use ($transaction, $file, $position, $caseMode, $digest): void {
            if ($transaction->xaPhase === XaPhase::PREPARE) {
                XaStore::prepare($db, $transaction);
            } elseif ($transaction->xaPhase?->usesPreparedBranch()) {
                XaStore::forget($db, $transaction);
            }
            $metadata = null;
            foreach ($transaction->getEvents() as $event) {
                if ($event->getType() === EventType::DDL) {
                    self::applyDdl($db, $event);
                    $metadata = $event->databaseCollation === null
                        ? ['dropped' => true] : ['collation' => $event->databaseCollation];
                }
            }
            if ($metadata !== null) {
                $count = (int) $db->query('SELECT COUNT(*) FROM cdc_schema')->fetchColumn();
                $metadata = self::header($caseMode, $count, $metadata);
            }
            self::updatePosition($db, $transaction->getServerUuid(), $file, $position,
                $transaction->getBinlogFile(), $transaction->getEndPosition(), $transaction->getTimestamp(), $digest, $metadata);
        });
    }

    /** 轮转位置取自 ROTATE 事件体，保留最近一次确认的事务时间。 */
    public function rotate(
        string $uuid, string $file, int $position, string $newFile, int $newPosition, ?int $timestamp, string $digest,
    ): void {
        $this->write(static function (PDO $db) use ($uuid, $file, $position, $newFile, $newPosition, $timestamp, $digest): void {
            self::updatePosition($db, $uuid, $file, $position, $newFile, $newPosition, $timestamp, $digest);
        });
    }

    /** 始终以最后一次实际落盘的位点校验写入，允许合并多个空事务。 */
    private static function updatePosition(
        PDO $db, string $uuid, string $file, int $position,
        string $newFile, int $newPosition, ?int $timestamp, string $digest, ?string $metadata = null,
    ): void {
        self::validateDigest($digest);
        $set = 'binlog_file = ?, binlog_position = ?, updated_at = ?, event_timestamp = ?, history_digest = ?';
        $args = [$newFile, $newPosition, time(), $timestamp, $digest];
        if ($metadata !== null) {
            $set .= ', schema_json = ?';
            $args[] = $metadata;
        }
        $update = $db->prepare("UPDATE cdc_checkpoint SET {$set}
            WHERE id = 1 AND server_uuid = ? AND binlog_file = ? AND binlog_position = ?");
        $update->execute([...$args, $uuid, $file, $position]);
        if ($update->rowCount() !== 1) {
            throw new CheckpointException(CheckpointError::INVALID_POSITION, '已确认位点发生变化或断点不存在');
        }
    }

    private function write(callable $operation): void
    {
        try {
            $db = $this->writer ??= $this->open(false);
            $db->beginTransaction();
            try {
                $operation($db);
                $db->commit();
            } catch (\Throwable $error) {
                if ($db->inTransaction()) {
                    $db->rollBack();
                }
                throw $error;
            }
        } catch (PDOException $error) {
            throw $this->storageError($error);
        } catch (\JsonException $error) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '无法序列化断点结构', $error);
        }
    }

    private static function validateDigest(?string $digest): void
    {
        if ($digest === null || !preg_match('/^[0-9a-f]{64}$/D', $digest)) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点日志摘要缺失或格式错误');
        }
    }

    private function validate(Checkpoint $checkpoint): void
    {
        self::validateDigest($checkpoint->historyDigest);
        $definitions = $checkpoint->schemaMetadata['tables'] ?? null;
        if (!is_array($definitions) || count($definitions) !== count($checkpoint->tables)) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点的列清单和表定义不一致');
        }
        try {
            SchemaRepository::fromCheckpoint($checkpoint);
        } catch (SchemaException | \TypeError $error) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点结构无效：' . $error->getMessage(), $error);
        }
    }

    private function storageError(PDOException $error): CheckpointException
    {
        return new CheckpointException(CheckpointError::STORAGE_ERROR, '断点存储失败：' . $error->getMessage(), $error);
    }
}
