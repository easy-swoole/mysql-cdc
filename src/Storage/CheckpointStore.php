<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\Binlog\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\GtidSet;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\GtidProgress;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;
use PDO;
use PDOException;
use PDOStatement;

/** @internal 一个 SQLite 文件对应一个订阅。写操作由调用方持有订阅锁。 */
final class CheckpointStore
{
    private const SCHEMA_VERSION = 9;
    private const JSON = JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE;
    private const UPDATE_POSITION = 'UPDATE cdc_checkpoint SET binlog_file = ?, binlog_position = ?,
        updated_at = ?, event_timestamp = ?, last_gtid = ?, server_uuid = ?, gtid_set = ?, source_host = ?, source_port = ?';
    private const WHERE_POSITION = ' WHERE id = 1 AND server_uuid = ? AND binlog_file = ? AND binlog_position = ?';
    private ?PDO $writer = null;
    private bool $staging = false;
    private ?PDOStatement $positionUpdate = null;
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
        $this->positionUpdate = null;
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
        }
        return $db;
    }

    public function isStaging(): bool
    {
        return $this->staging;
    }

    /** 主库只作为旧准备段的查询来源。新准备段和删除标记只写到工作文件。 */
    public function stage(Checkpoint $checkpoint, string $source): void
    {
        $this->initialize($checkpoint);
        try {
            $this->writer->prepare('ATTACH DATABASE ? AS original')->execute([$source]);
            $this->writer->exec('CREATE TABLE removed (xid TEXT PRIMARY KEY NOT NULL)');
            $this->writer->exec('CREATE TEMP VIEW inherited_xa AS
            SELECT * FROM original.cdc_xa_transaction AS x
            WHERE NOT EXISTS (SELECT 1 FROM main.removed WHERE xid = x.xid)');
            $this->staging = true;
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
    }

    /** 只有正式文件参加写入。ATTACH 的工作库只用于 SELECT，WAL 无需跨库提交。 */
    public function publish(Checkpoint $old, Checkpoint $next, string $path): void
    {
        try {
            $db = $this->writer ??= $this->open(false);
            $db->prepare('ATTACH DATABASE ? AS candidate')->execute([$path]);
            $this->write(function (PDO $db) use ($old, $next): void {
                $header = $db->query('SELECT schema_json FROM candidate.cdc_checkpoint WHERE id = 1')->fetchColumn();
                $this->updatePosition($db, $old->serverUuid, $old->file, $old->position, $next->file, $next->position,
                    $next->eventTimestamp, $next->lastGtid, $header, $next->updatedAt, GtidProgress::from($next));
                $db->exec('DELETE FROM main.cdc_schema');
                $db->exec('INSERT INTO main.cdc_schema SELECT * FROM candidate.cdc_schema ORDER BY rowid');
                $db->exec('DELETE FROM main.cdc_xa_transaction WHERE xid IN (SELECT xid FROM candidate.removed)');
                $db->exec('INSERT INTO main.cdc_xa_transaction SELECT * FROM candidate.cdc_xa_transaction ORDER BY rowid');
                $db->exec('INSERT INTO main.cdc_xa_chunk SELECT * FROM candidate.cdc_xa_chunk');
            });
        } catch (PDOException $error) {
            throw $this->storageError($error);
        } finally {
            $this->close();
        }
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
        return $this->loadSnapshot()?->checkpoint;
    }

    public function loadSnapshot(): ?StartupSnapshot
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
            if ((bool) $row['gtid_mode'] !== ($row['gtid_set'] !== null)) {
                throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点模式与 GTID 集合不匹配');
            }
            $checkpoint = new Checkpoint(
                $row['server_uuid'], $row['db_name'], $row['binlog_file'], $row['binlog_position'],
                $tables, $metadata, $schema['lowerCaseTableNames'],
                $row['created_at'], $row['updated_at'], $row['event_timestamp'], $row['last_gtid'], $row['gtid_set'],
                $row['source_host'] === null ? null : ['host' => $row['source_host'], 'port' => $row['source_port']],
            );
        } catch (PDOException $error) {
            throw $this->storageError($error);
        } catch (\InvalidArgumentException $error) {
            throw new CheckpointException(CheckpointError::INVALID_POSITION, $error->getMessage(), $error);
        } catch (\JsonException | \TypeError $error) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '无法解析断点结构', $error);
        }
        return self::validate($checkpoint);
    }

    public function forgetPendingXa(string $xid): void
    {
        if (!is_file($this->path)) {
            throw new CheckpointException(CheckpointError::XA_NOT_FOUND, "缺少 XA PREPARE {$xid}");
        }
        $this->write(static function (PDO $db) use ($xid): void {
            if (!self::hasTable($db, 'cdc_xa_transaction')) {
                throw new CheckpointException(CheckpointError::XA_NOT_FOUND, "缺少 XA PREPARE {$xid}");
            }
            XaStore::forget($db, $xid);
        });
    }

    /** 清空订阅时不依赖原有快照可解析，也不删除数据库或锁文件。 */
    public function clear(): void
    {
        if (!is_file($this->path)) {
            return;
        }
        $this->write(self::dropTables(...));
    }

    /** VACUUM 不能在事务内执行，使用独立连接并保留所有已提交的数据。 */
    public function vacuum(): void
    {
        if (!is_file($this->path)) {
            return;
        }
        try {
            $this->open(false)->exec('VACUUM');
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
    }

    private static function dropTables(PDO $db): void
    {
        $db->exec('DROP TABLE IF EXISTS cdc_xa_chunk');
        $db->exec('DROP TABLE IF EXISTS cdc_xa_transaction');
        $db->exec('DROP TABLE IF EXISTS cdc_schema');
        $db->exec('DROP TABLE IF EXISTS cdc_checkpoint');
    }

    private static function hasTable(PDO $db, string $name): bool
    {
        $statement = $db->prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?");
        $statement->execute([$name]);
        return (bool) $statement->fetchColumn();
    }

    /** 首次采集禁止覆盖。重置时原子替换所有表及位点。 */
    public function initialize(Checkpoint $checkpoint, bool $replace = false): StartupSnapshot
    {
        $snapshot = self::validate($checkpoint);
        $this->write(static function (PDO $db) use ($checkpoint, $replace): void {
            if ($replace) {
                self::dropTables($db);
            }
            XaStore::create($db);
            $db->exec('CREATE TABLE cdc_checkpoint (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                server_uuid TEXT NOT NULL,
                db_name TEXT NOT NULL,
                binlog_file TEXT NOT NULL,
                binlog_position INTEGER NOT NULL,
                schema_json TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                event_timestamp INTEGER,
                last_gtid TEXT,
                gtid_mode INTEGER NOT NULL,
                gtid_set TEXT,
                source_host TEXT,
                source_port INTEGER
            )');
            $db->exec('CREATE TABLE cdc_schema (
                table_name TEXT PRIMARY KEY NOT NULL,
                definition TEXT NOT NULL
            )');
            $statement = $db->prepare("INSERT INTO cdc_checkpoint
                (id, server_uuid, db_name, binlog_file, binlog_position, schema_json, created_at, updated_at, event_timestamp,
                 last_gtid, gtid_mode, gtid_set, source_host, source_port)
                VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
            $metadata = $checkpoint->schemaMetadata;
            unset($metadata['tables']);
            $statement->execute([
                $checkpoint->serverUuid, $checkpoint->database, $checkpoint->file, $checkpoint->position,
                self::header($checkpoint->lowerCaseTableNames, count($checkpoint->tables), $metadata),
                $checkpoint->createdAt, $checkpoint->updatedAt, $checkpoint->eventTimestamp, $checkpoint->lastGtid,
                (int) ($checkpoint->gtidSet !== null), $checkpoint->gtidSet,
                $checkpoint->sourceAddress['host'] ?? null, $checkpoint->sourceAddress['port'] ?? null,
            ]);
            foreach ($checkpoint->tables as $name => $columns) {
                self::saveTable($db, (string) $name, $columns, $checkpoint->schemaMetadata['tables'][$name]);
            }
        });
        return $snapshot;
    }

    /** 仅替换结构，保留断点事件时间、GTID 及待决载荷。 */
    public function refreshSchema(Checkpoint $old, Checkpoint $fresh): Checkpoint
    {
        $updated = new Checkpoint(
            $old->serverUuid, $old->database, $old->file, $old->position, $fresh->tables, $fresh->schemaMetadata,
            $old->lowerCaseTableNames, $old->createdAt, time(), $old->eventTimestamp, $old->lastGtid, $old->gtidSet, $old->sourceAddress,
        );
        self::validate($updated);
        $this->write(function (PDO $db) use ($updated): void {
            $db->exec('DELETE FROM cdc_schema');
            $metadata = $updated->schemaMetadata;
            foreach ($updated->tables as $name => $columns) {
                self::saveTable($db, (string) $name, $columns, $metadata['tables'][$name]);
            }
            unset($metadata['tables']);
            $this->updatePosition($db, $updated->serverUuid, $updated->file, $updated->position,
                $updated->file, $updated->position, $updated->eventTimestamp, $updated->lastGtid,
                self::header($updated->lowerCaseTableNames, count($updated->tables), $metadata), $updated->updatedAt,
                GtidProgress::from($updated));
        });
        return $updated;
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
                self::saveTable($db, $change->afterTable, ...SnapshotCodec::encodeTable($table));
            }
        }
    }

    /** 在回调之前取出准备段，回调期间不持有 SQLite 写事务。 */
    public function restoreXa(
        Transaction $end, ?TransactionLimits $limits = null, BufferOptions $buffer = new BufferOptions(),
    ): Transaction {
        try {
            $db = $this->writer ??= $this->open(false);
            return XaStore::restore($db, $end, $this->staging, $limits, $buffer);
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
    }

    /** 回调成功后调用。DML 只写位点，DDL 与受影响的表在同一事务内提交。 */
    public function advance(
        Transaction $transaction, string $file, int $position, int $caseMode,
        ?GtidProgress $progress = null, ?string $oldUuid = null,
    ): void {
        $this->write(function (PDO $db) use ($transaction, $file, $position, $caseMode, $progress, $oldUuid): void {
            if ($transaction->xaPhase === XaPhase::PREPARE) {
                if ($this->staging) {
                    $exists = $db->prepare('SELECT 1 FROM inherited_xa WHERE xid = ?');
                    $exists->execute([$transaction->getXaId()]);
                    if ($exists->fetchColumn()) {
                        throw new CheckpointException(CheckpointError::XA_ALREADY_EXISTS,
                            "重复 XA PREPARE {$transaction->getXaId()}");
                    }
                }
                XaStore::prepare($db, $transaction);
            } elseif ($transaction->xaPhase?->usesPreparedBranch()) {
                XaStore::forget($db, $transaction->getXaId(), $this->staging);
            }
            $metadata = null;
            foreach ($transaction->getDdlEvents() as $event) {
                self::applyDdl($db, $event);
                $metadata = $event->databaseCollation === null
                    ? ['dropped' => true] : ['collation' => $event->databaseCollation];
            }
            if ($metadata !== null) {
                $count = (int) $db->query('SELECT COUNT(*) FROM cdc_schema')->fetchColumn();
                $metadata = self::header($caseMode, $count, $metadata);
            }
            $this->updatePosition($db, $oldUuid ?? $transaction->getServerUuid(), $file, $position,
                $transaction->getBinlogFile(), $transaction->getEndPosition(), $transaction->getTimestamp(),
                $transaction->getGtid(), $metadata, progress: $progress);
        });
    }

    /** 无结构或待决分支变化时，批次、轮转和批准跳过的结束段共用此路径。 */
    public function advancePosition(
        string $uuid, string $file, int $position, string $newFile, int $newPosition, ?int $timestamp,
        ?string $lastGtid = null, ?GtidProgress $progress = null,
    ): void {
        $this->write(function (PDO $db) use ($uuid, $file, $position, $newFile, $newPosition, $timestamp, $lastGtid, $progress): void {
            $this->updatePosition($db, $uuid, $file, $position, $newFile, $newPosition, $timestamp, $lastGtid, progress: $progress);
        });
    }

    /** 始终以最后一次实际落盘的位点校验写入，允许合并多个完整事务。 */
    private function updatePosition(
        PDO $db, string $uuid, string $file, int $position,
        string $newFile, int $newPosition, ?int $timestamp, ?string $lastGtid,
        ?string $metadata = null,
        ?int $updatedAt = null, ?GtidProgress $progress = null,
    ): void {
        $args = [$newFile, $newPosition, $updatedAt ?? time(), $timestamp, $lastGtid,
            $progress?->uuid ?? $uuid, $progress ? (string) $progress->set : null,
            $progress->address['host'] ?? null, $progress->address['port'] ?? null];
        if ($metadata === null) {
            $update = $this->positionUpdate ??= $db->prepare(self::UPDATE_POSITION . self::WHERE_POSITION);
        } else {
            $update = $db->prepare(self::UPDATE_POSITION . ', schema_json = ?' . self::WHERE_POSITION);
            $args[] = $metadata;
        }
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
                $this->positionUpdate = null;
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

    private static function validate(Checkpoint $checkpoint): StartupSnapshot
    {
        if ($checkpoint->lastGtid !== null) {
            try {
                GtidIdentifier::parse($checkpoint->lastGtid);
            } catch (\InvalidArgumentException $error) {
                throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点 GTID 无效', $error);
            }
        }
        if ($checkpoint->gtidSet !== null) {
            try {
                $set = GtidSet::parse($checkpoint->gtidSet);
                if (($checkpoint->sourceAddress['host'] ?? '') === '' || !is_int($checkpoint->sourceAddress['port'] ?? null)
                    || ($checkpoint->lastGtid !== null && !$set->contains(GtidIdentifier::parse($checkpoint->lastGtid)))) {
                    throw new \InvalidArgumentException('断点地址或最近 GTID 与集合不一致');
                }
            } catch (\InvalidArgumentException $error) {
                throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点 GTID 集合无效', $error);
            }
        }
        $definitions = $checkpoint->schemaMetadata['tables'] ?? null;
        if (!is_array($definitions) || count($definitions) !== count($checkpoint->tables)) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点的列清单和表定义不一致');
        }
        try {
            return new StartupSnapshot($checkpoint);
        } catch (SchemaException | \TypeError $error) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点结构无效：' . $error->getMessage(), $error);
        }
    }

    private function storageError(PDOException $error): CheckpointException
    {
        return new CheckpointException(CheckpointError::STORAGE_ERROR, '断点存储失败：' . $error->getMessage(), $error);
    }
}
