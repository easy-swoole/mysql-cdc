<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\CheckpointProgress;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;
use PDO;
use PDOException;
use PDOStatement;

/** @internal 一个 SQLite 文件对应一个订阅。写操作由调用方持有订阅锁。 */
final class CheckpointStore
{
    private const UPDATE_POSITION = 'UPDATE cdc_checkpoint SET binlog_file = ?, binlog_position = ?,
        updated_at = ?, event_timestamp = ?, last_gtid = ?, server_uuid = ?, gtid_set = ?, source_host = ?, source_port = ?';
    private const WHERE_POSITION = ' WHERE id = 1 AND server_uuid = ? AND binlog_file = ? AND binlog_position = ?';
    private ?PDO $writer = null;
    private ?SeekWorkspace $workspace = null;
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
        $this->workspace = null;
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

    /** 工作库仅复制起点记录，表结构和待决分支按需读取。 */
    public function stage(string $source): void
    {
        $this->write(static function (PDO $db) use ($source): void {
            XaStore::create($db);
            SeekWorkspace::inherit($db, $source);
        });
        $this->workspace = new SeekWorkspace($this->writer);
    }

    /** 以复核后的 B 和内存进度为准。无结构变化时直接复用起点的表定义。 */
    public function stagedCheckpoint(Checkpoint $old, CheckpointProgress $progress): Checkpoint
    {
        try {
            [$tables, $metadata] = $this->workspace->stagedSchema($old);
        } catch (PDOException $error) {
            throw $this->storageError($error);
        } catch (\JsonException | \TypeError $error) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '无法解析工作库结构', $error);
        }
        return new Checkpoint($old->serverUuid, $old->database, $progress->position->file, $progress->position->position,
            $tables, $metadata, $old->lowerCaseTableNames, $old->createdAt, time(),
            $progress->timestamp, $progress->lastGtid, $progress->gtidSet, $progress->sourceAddress);
    }

    /** 只有正式文件参加写入。ATTACH 的工作库只用于 SELECT，WAL 无需跨库提交。 */
    public function publish(Checkpoint $old, Checkpoint $next, string $path): void
    {
        try {
            $db = $this->writer ??= $this->open(false);
            SeekWorkspace::attachCandidate($db, $path);
            $this->write(function (PDO $db) use ($old, $next): void {
                $header = SeekWorkspace::header($db);
                $this->updatePosition($db, BinlogPosition::from($old), CheckpointProgress::from($next),
                    $header, $next->updatedAt);
                SeekWorkspace::merge($db);
            });
        } catch (PDOException $error) {
            throw $this->storageError($error);
        } finally {
            $this->close();
        }
    }

    public function pendingXa(): array
    {
        try {
            $db = $this->openReadSnapshot('cdc_xa_transaction');
            if ($db === null) {
                return [];
            }
            $pending = XaStore::pending($db);
            $db->commit();
            return $pending;
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
    }

    public function load(): ?Checkpoint
    {
        return $this->loadSnapshot()?->checkpoint;
    }

    /** 表存在性检查和后续查询共享一个读快照，避免并发清空时读到两种状态。 */
    private function openReadSnapshot(string $table): ?PDO
    {
        if (!is_file($this->path)) {
            return null;
        }
        $db = $this->open(true);
        $db->beginTransaction();
        return self::hasTable($db, $table) ? $db : null;
    }

    public function loadPosition(): ?BinlogPosition
    {
        try {
            $db = $this->openReadSnapshot('cdc_checkpoint');
            if ($db === null) {
                return null;
            }
            $row = $db->query('SELECT binlog_file, binlog_position, server_uuid FROM cdc_checkpoint WHERE id = 1')
                ->fetch(PDO::FETCH_ASSOC);
            $db->commit();
            if ($row === false) {
                return null;
            }
            BinlogPosition::checkOffset($row['binlog_file'], $row['binlog_position']);
            return new BinlogPosition($row['binlog_file'], $row['binlog_position'], $row['server_uuid']);
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
    }

    public function loadSnapshot(): ?StartupSnapshot
    {
        try {
            $db = $this->openReadSnapshot('cdc_checkpoint');
            if ($db === null) {
                return null;
            }
            $row = $db->query('SELECT * FROM cdc_checkpoint WHERE id = 1')->fetch(PDO::FETCH_ASSOC);
            if ($row === false) {
                return null;
            }
            [$tables, $metadata, $caseMode] = SchemaStore::load($row['schema_json'],
                $db->query('SELECT table_name, definition FROM main.cdc_schema ORDER BY rowid'));
            $db->commit();
            if ((bool) $row['gtid_mode'] !== ($row['gtid_set'] !== null)) {
                throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点模式与 GTID 集合不匹配');
            }
            $checkpoint = new Checkpoint(
                $row['server_uuid'], $row['db_name'], $row['binlog_file'], $row['binlog_position'],
                $tables, $metadata, $caseMode,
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
            SchemaStore::create($db);
            $statement = $db->prepare("INSERT INTO cdc_checkpoint
                (id, server_uuid, db_name, binlog_file, binlog_position, schema_json, created_at, updated_at, event_timestamp,
                 last_gtid, gtid_mode, gtid_set, source_host, source_port)
                VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)");
            $statement->execute([
                $checkpoint->serverUuid, $checkpoint->database, $checkpoint->file, $checkpoint->position,
                SchemaStore::replace($db, $checkpoint),
                $checkpoint->createdAt, $checkpoint->updatedAt, $checkpoint->eventTimestamp, $checkpoint->lastGtid,
                (int) ($checkpoint->gtidSet !== null), $checkpoint->gtidSet,
                $checkpoint->sourceAddress['host'] ?? null, $checkpoint->sourceAddress['port'] ?? null,
            ]);
        });
        return $snapshot;
    }

    /** 仅替换结构，保留断点事件时间、GTID 及待决载荷。 */
    public function refreshSchema(Checkpoint $old, Checkpoint $fresh): StartupSnapshot
    {
        $updated = new Checkpoint(
            $old->serverUuid, $old->database, $old->file, $old->position, $fresh->tables, $fresh->schemaMetadata,
            $old->lowerCaseTableNames, $old->createdAt, time(), $old->eventTimestamp, $old->lastGtid, $old->gtidSet, $old->sourceAddress,
        );
        $snapshot = self::validate($updated);
        $this->write(function (PDO $db) use ($updated): void {
            $this->updatePosition($db, BinlogPosition::from($updated), CheckpointProgress::from($updated),
                SchemaStore::replace($db, $updated), $updated->updatedAt);
        });
        return $snapshot;
    }

    /** 在回调之前取出准备段，回调期间不持有 SQLite 写事务。 */
    public function restoreXa(
        Transaction $end, ?EventBuffer $events, ?TransactionLimits $limits = null,
        bool $allowPartialRowImages = false,
    ): Transaction {
        try {
            $db = $this->writer ??= $this->open(false);
            return XaStore::restore($db, $end, $events, $limits, $allowPartialRowImages, $this->workspace);
        } catch (PDOException $error) {
            throw $this->storageError($error);
        }
    }

    /** 回调成功后调用。DML 只写位点，DDL 与受影响的表在同一事务内提交。 */
    public function advance(
        BinlogPosition $previous, CheckpointProgress $next, ?Transaction $transaction = null,
    ): void {
        $this->write(function (PDO $db) use ($previous, $next, $transaction): void {
            if ($transaction === null) {
                $this->updatePosition($db, $previous, $next);
                return;
            }
            if ($transaction->xaPhase === XaPhase::PREPARE) {
                $this->workspace?->checkPrepare($transaction->getXaId());
                XaStore::prepare($db, $transaction);
            } elseif ($transaction->xaPhase?->usesPreparedBranch()) {
                XaStore::forget($db, $transaction->getXaId(), $this->workspace);
            }
            $metadata = SchemaStore::apply($db, $transaction->getDdlEvents(), $transaction->schemaHeader, $this->workspace);
            $this->updatePosition($db, $previous, $next, $metadata);
        });
    }

    /** 始终用原节点的已确认位置作条件。新位置和集合按一次提交的冻结结果写入。 */
    private function updatePosition(
        PDO $db, BinlogPosition $previous, CheckpointProgress $next, ?string $metadata = null, ?int $updatedAt = null,
    ): void {
        $position = $next->position;
        $args = [$position->file, $position->position, $updatedAt ?? time(), $next->timestamp, $next->lastGtid,
            $position->serverUuid, $next->gtidSet, $next->sourceAddress['host'] ?? null, $next->sourceAddress['port'] ?? null];
        if ($metadata === null) {
            $update = $this->positionUpdate ??= $db->prepare(self::UPDATE_POSITION . self::WHERE_POSITION);
        } else {
            $update = $db->prepare(self::UPDATE_POSITION . ', schema_json = ?' . self::WHERE_POSITION);
            $args[] = $metadata;
        }
        $update->execute([...$args, $previous->serverUuid, $previous->file, $previous->position]);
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
        $definitions = $checkpoint->schemaMetadata['tables'] ?? null;
        if (!is_array($definitions) || count($definitions) !== count($checkpoint->tables)) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点的列清单和表定义不一致');
        }
        try {
            $snapshot = StartupSnapshot::from($checkpoint);
            $last = $checkpoint->lastGtid === null ? null : GtidIdentifier::parse($checkpoint->lastGtid);
            $set = $snapshot->gtidSet();
            if ($set !== null && (($checkpoint->sourceAddress['host'] ?? '') === ''
                || !is_int($checkpoint->sourceAddress['port'] ?? null) || ($last && !$set->contains($last)))) {
                throw new \InvalidArgumentException('断点地址或最近 GTID 与集合不一致');
            }
            return $snapshot;
        } catch (\InvalidArgumentException $error) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点 GTID 无效', $error);
        } catch (SchemaException | \TypeError $error) {
            throw new CheckpointException(CheckpointError::INVALID_SCHEMA, '断点结构无效：' . $error->getMessage(), $error);
        }
    }

    private function storageError(PDOException $error): CheckpointException
    {
        return new CheckpointException(CheckpointError::STORAGE_ERROR, '断点存储失败：' . $error->getMessage(), $error);
    }
}
