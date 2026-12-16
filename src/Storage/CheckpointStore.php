<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use PDO;
use PDOException;

/** @internal 一个 SQLite 文件对应一个订阅。写操作由调用方持有订阅锁。 */
final class CheckpointStore
{
    private const SCHEMA_VERSION = 3;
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
        }
        return $db;
    }

    public function load(): ?Checkpoint
    {
        if (!is_file($this->path)) {
            return null;
        }
        try {
            $db = $this->open(true);
            if (!$this->hasTable($db)) {
                return null;
            }
            $row = $db->query('SELECT * FROM cdc_checkpoint WHERE id = 1')->fetch(PDO::FETCH_ASSOC);
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
        if ($row === false) {
            return null;
        }
        try {
            $schema = json_decode($row['schema_json'], true, 512, JSON_THROW_ON_ERROR);
            if (($schema['version'] ?? null) !== self::SCHEMA_VERSION
                || !isset($schema['tables'], $schema['metadata'], $schema['lowerCaseTableNames'])) {
                throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点结构不完整或格式不支持');
            }
            $checkpoint = new Checkpoint(
                $row['server_uuid'], $row['db_name'], $row['binlog_file'], $row['binlog_position'],
                $schema['tables'], $schema['metadata'], $schema['lowerCaseTableNames'],
                $row['created_at'], $row['updated_at'], $row['event_timestamp'],
            );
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
        try {
            $db = $this->open(false);
            if ($this->hasTable($db)) {
                $db->exec('DELETE FROM cdc_checkpoint WHERE id = 1');
            }
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
    }

    private function hasTable(PDO $db): bool
    {
        return (bool) $db->query("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'cdc_checkpoint'")->fetchColumn();
    }

    /** 首次采集禁止覆盖。显式重置通过单条语句原子替换，失败时保留上一个断点。 */
    public function initialize(Checkpoint $checkpoint, bool $replace = false): void
    {
        $this->validate($checkpoint);
        try {
            $json = json_encode([
                'version' => self::SCHEMA_VERSION,
                'lowerCaseTableNames' => $checkpoint->lowerCaseTableNames,
                'tables' => $checkpoint->tables,
                'metadata' => $checkpoint->schemaMetadata,
            ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE);
            $db = $this->open(false);
            $db->exec('CREATE TABLE IF NOT EXISTS cdc_checkpoint (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                server_uuid TEXT NOT NULL,
                db_name TEXT NOT NULL,
                binlog_file TEXT NOT NULL,
                binlog_position INTEGER NOT NULL,
                schema_json TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                event_timestamp INTEGER
            )');
            $insert = $replace ? 'INSERT OR REPLACE' : 'INSERT';
            $statement = $db->prepare("{$insert} INTO cdc_checkpoint
                (id, server_uuid, db_name, binlog_file, binlog_position, schema_json, created_at, updated_at, event_timestamp)
                VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?)");
            $statement->execute([
                $checkpoint->serverUuid, $checkpoint->database, $checkpoint->file, $checkpoint->position,
                $json, $checkpoint->createdAt, $checkpoint->updatedAt, $checkpoint->eventTimestamp,
            ]);
        } catch (PDOException $error) {
            throw $this->storageError($error);
        } catch (\JsonException $error) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '无法序列化断点结构', $error);
        }
    }

    private function validate(Checkpoint $checkpoint): void
    {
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
