<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Transaction;
use PDO;

/** @internal 与位点共用 SQLite 连接和事务。仅保存待决分支，每张涉及的表保留一份当时的结构。 */
final class XaStore
{
    public static function create(PDO $db): void
    {
        $db->exec('CREATE TABLE IF NOT EXISTS cdc_xa_transaction (
            xid TEXT PRIMARY KEY NOT NULL,
            prepare_gtid TEXT,
            binlog_file TEXT NOT NULL,
            binlog_position INTEGER NOT NULL,
            payload BLOB NOT NULL
        )');
    }

    public static function prepare(PDO $db, Transaction $tx): void
    {
        $tables = $rows = $sqlIds = [];
        foreach ($tx->getEvents() as $event) {
            $table = $event->getTable();
            $schema = $event->getSchema();
            $tables[$table] ??= [$schema->getColumns(), SnapshotCodec::encodeMetadata($schema)];
            // 批量写入时整条原始 SQL 只保存一次，避免按行复制大语句。
            $sql = $event->getSql();
            $sqlId = $sql === null ? null : ($sqlIds[$sql] ??= count($sqlIds));
            $rows[] = [$event->getType()->value, $event->getDatabase(), $table, $event->getBefore(),
                $event->getAfter(), $event->getTimestamp(), $sqlId];
        }
        // 只序列化标量和数组，保留二进制字段、NULL 及整数类型。外库分支也存空记录。
        $payload = serialize([$tables, array_keys($sqlIds), $rows]);
        $insert = $db->prepare('INSERT INTO cdc_xa_transaction
            (xid, prepare_gtid, binlog_file, binlog_position, payload) VALUES (?, ?, ?, ?, ?)');
        $insert->bindValue(1, $tx->getXaId());
        $insert->bindValue(2, $tx->getGtid());
        $insert->bindValue(3, $tx->getBinlogFile());
        $insert->bindValue(4, $tx->getEndPosition(), PDO::PARAM_INT);
        $digest = self::digest($tx->getXaId(), $tx->getGtid(), $payload);
        $insert->bindValue(5, $digest . $payload, PDO::PARAM_LOB);
        $insert->execute();
    }

    public static function restore(PDO $db, Transaction $commit): Transaction
    {
        $select = $db->prepare('SELECT prepare_gtid, payload FROM cdc_xa_transaction WHERE xid = ?');
        $select->execute([$commit->getXaId()]);
        $record = $select->fetch(PDO::FETCH_ASSOC);
        if ($record === false) {
            throw new CheckpointException(CheckpointError::XA_NOT_FOUND,
                "缺少 XA PREPARE {$commit->getXaId()}，可能早于订阅起点或待决记录已丢失");
        }
        $payload = substr($record['payload'], 32);
        $digest = self::digest($commit->getXaId(), $record['prepare_gtid'], $payload);
        if (!hash_equals(substr($record['payload'], 0, 32), $digest)) {
            throw new CheckpointException(CheckpointError::INVALID_XA, 'XA 准备段校验失败');
        }
        [$tables, $sql, $rows] = unserialize($payload, ['allowed_classes' => false]);
        $schemas = $events = [];
        foreach ($rows as [$type, $database, $name, $before, $after, $timestamp, $sqlId]) {
            $schemas[$name] ??= SnapshotCodec::decodeTable(...$tables[$name]);
            $events[] = Event::dml(EventType::from($type), $database, $name, $schemas[$name],
                $before, $after, $timestamp, $sqlId === null ? null : $sql[$sqlId]);
        }
        return $commit->withPreparedEvents($events, $record['prepare_gtid']);
    }

    private static function digest(string $xid, ?string $gtid, string $payload): string
    {
        $context = hash_init('sha256');
        hash_update($context, $xid . "\0" . $gtid . "\0");
        hash_update($context, $payload);
        return hash_final($context, true);
    }

    public static function forget(PDO $db, Transaction $tx): void
    {
        $delete = $db->prepare('DELETE FROM cdc_xa_transaction WHERE xid = ?');
        $delete->execute([$tx->getXaId()]);
        if ($delete->rowCount() !== 1) {
            throw new CheckpointException(CheckpointError::XA_NOT_FOUND, "缺少 XA PREPARE {$tx->getXaId()}");
        }
    }
}
