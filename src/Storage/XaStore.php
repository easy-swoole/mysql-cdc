<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Schema\Table;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;
use PDO;

/** @internal 与位点共用 SQLite 连接和事务。仅保存待决分支，每张涉及的表保留一份当时的结构。 */
final class XaStore
{
    // BLOB 依次存放版本、源端准备时间、行数、SHA-256 和序列化数据。
    private const VERSION = 2;
    private const HEADER_SIZE = 9;
    private const DIGEST_SIZE = 32;

    public static function create(PDO $db): void
    {
        $db->exec('CREATE TABLE cdc_xa_transaction (
            xid TEXT PRIMARY KEY NOT NULL,
            prepare_gtid TEXT,
            binlog_file TEXT NOT NULL,
            binlog_position INTEGER NOT NULL,
            binlog_start INTEGER NOT NULL,
            payload BLOB NOT NULL
        )');
    }

    /** @return list<string> */
    private static function floatingColumns(Table $schema): array
    {
        $names = [];
        foreach ($schema->columns() as $column) {
            if ($column->columnType->base->isFloatingPoint()) {
                $names[] = $column->name;
            }
        }
        return $names;
    }

    /** 仅处理有值的浮点列，避免 serialize_precision 舍入。缺列与 NULL 原样保留。 */
    private static function convertFloats(?array $image, array $columns, bool $encode): ?array
    {
        if ($image === null) {
            return null;
        }
        foreach ($columns as $name) {
            if (!isset($image[$name])) {
                continue;
            }
            if ($encode) {
                $image[$name] = pack('e', $image[$name]);
            } else {
                if (!is_string($image[$name]) || strlen($image[$name]) !== 8) {
                    throw new \UnexpectedValueException('浮点列编码长度异常');
                }
                $image[$name] = unpack('e', $image[$name])[1];
            }
        }
        return $image;
    }

    public static function prepare(PDO $db, Transaction $tx): void
    {
        $tables = $floats = $rows = $sqlIds = $statements = [];
        foreach ($tx->getEvents() as $event) {
            $table = $event->getTable();
            $schema = $event->getSchema();
            $tables[$table] ??= SnapshotCodec::encodeTable($schema);
            $columns = $floats[$table] ??= self::floatingColumns($schema);
            // 批量写入时整条原始 SQL 只保存一次，避免按行复制大语句。
            $sql = $event->getSql();
            if ($sql !== null && !isset($sqlIds[$sql])) {
                $sqlIds[$sql] = count($statements);
                $statements[] = $sql;
            }
            $sqlId = $sql === null ? null : $sqlIds[$sql];
            $rows[] = [$event->getType()->value, $event->getDatabase(), $table,
                self::convertFloats($event->getBefore(), $columns, true),
                self::convertFloats($event->getAfter(), $columns, true), $event->getTimestamp(), $sqlId];
        }
        // 只序列化标量和数组，保留二进制字段、NULL 及整数类型。外库分支也存空记录。
        $header = pack('CNN', self::VERSION, $tx->getTimestamp(), count($rows));
        $payload = serialize([$tables, $statements, $rows]);
        unset($tables, $statements, $rows, $sqlIds);
        $insert = $db->prepare('INSERT INTO cdc_xa_transaction
            (xid, prepare_gtid, binlog_file, binlog_position, binlog_start, payload)
            VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(xid) DO NOTHING');
        $insert->bindValue(1, $tx->getXaId());
        $insert->bindValue(2, $tx->getGtid());
        $insert->bindValue(3, $tx->getBinlogFile());
        $insert->bindValue(4, $tx->getEndPosition(), PDO::PARAM_INT);
        $digest = self::digest($tx->getXaId(), $tx->getGtid(), $header, $payload);
        $insert->bindValue(5, $tx->getStartPosition(), PDO::PARAM_INT);
        $insert->bindValue(6, $header . $digest . $payload, PDO::PARAM_LOB);
        unset($payload);
        $insert->execute();
        if ($insert->rowCount() !== 1) {
            throw new CheckpointException(CheckpointError::XA_ALREADY_EXISTS, "重复 XA PREPARE {$tx->getXaId()}");
        }
    }

    /** 监控只读固定长度头部，不加载行镜像。 */
    public static function pending(PDO $db): array
    {
        $result = [];
        $size = self::HEADER_SIZE;
        $query = $db->query("SELECT xid, prepare_gtid, binlog_file, binlog_position,
            substr(payload, 1, {$size}) AS header, length(payload) AS payload_bytes FROM cdc_xa_transaction ORDER BY rowid");
        while ($row = $query->fetch(PDO::FETCH_ASSOC)) {
            $info = self::header($row['header']);
            unset($row['header']);
            $result[] = $row + $info;
        }
        return $result;
    }

    private static function header(string $header): array
    {
        if (strlen($header) !== self::HEADER_SIZE || ord($header[0]) !== self::VERSION) {
            throw new CheckpointException(CheckpointError::INVALID_XA, 'XA 准备段格式不支持或头部不完整');
        }
        return unpack('Cversion/Nprepared_at/Nevent_count', $header);
    }

    private static function select(PDO $db, Transaction $end, bool $staging, string $columns): array
    {
        $sql = "SELECT {$columns} FROM cdc_xa_transaction WHERE xid = :xid";
        if ($staging) {
            $sql .= " UNION ALL SELECT {$columns} FROM inherited_xa WHERE xid = :xid";
        }
        $select = $db->prepare($sql);
        $select->execute(['xid' => $end->getXaId()]);
        $record = $select->fetch(PDO::FETCH_ASSOC);
        if ($record === false) {
            throw new CheckpointException(CheckpointError::XA_NOT_FOUND,
                "缺少 XA PREPARE {$end->getXaId()}，可能早于订阅起点或待决记录已丢失");
        }
        return $record;
    }

    public static function restore(
        PDO $db, Transaction $end, bool $staging = false, ?TransactionLimits $limits = null,
    ): Transaction {
        if ($limits !== null) {
            // 重启后限额可能已收紧。先读固定长度头部，超限时不把完整载荷取回 PHP。
            $size = self::HEADER_SIZE;
            $meta = self::select($db, $end, $staging, "prepare_gtid, binlog_file, binlog_start, binlog_position,
                substr(payload, 1, {$size}) AS header");
            $limits->checkBytes($meta['binlog_file'], $meta['binlog_start'], $meta['prepare_gtid'], $meta['binlog_position']);
            $limits->checkEvents($meta['binlog_file'], $meta['binlog_start'], $meta['prepare_gtid'],
                self::header($meta['header'])['event_count']);
        }
        $record = self::select($db, $end, $staging, 'prepare_gtid, payload');
        $gtid = $record['prepare_gtid'];
        $header = substr($record['payload'], 0, self::HEADER_SIZE);
        $info = self::header($header);
        $digest = substr($record['payload'], self::HEADER_SIZE, self::DIGEST_SIZE);
        $payload = substr($record['payload'], self::HEADER_SIZE + self::DIGEST_SIZE);
        unset($record);
        if (!hash_equals($digest, self::digest($end->getXaId(), $gtid, $header, $payload))) {
            throw new CheckpointException(CheckpointError::INVALID_XA, 'XA 准备段校验失败');
        }
        try {
            // 反序列化失败时由下方检查统一报告 INVALID_XA。
            $data = @unserialize($payload, ['allowed_classes' => false]);
            unset($payload);
            if (!is_array($data) || !array_is_list($data) || count($data) !== 3
                || !is_array($data[0]) || !array_is_list($data[1]) || !array_is_list($data[2])
                || count($data[2]) !== $info['event_count']) {
                throw new \UnexpectedValueException('准备段结构或行数不一致');
            }
            [$tables, $sql, $rows] = $data;
            unset($data);
            $schemas = $floats = [];
            // 逐项替换已解码的行，避免同时保留两份完整列表。
            for ($i = 0, $count = count($rows); $i < $count; ++$i) {
                $row = $rows[$i];
                if (!array_is_list($row) || count($row) !== 7) {
                    throw new \UnexpectedValueException('行记录不完整');
                }
                [$type, $database, $name, $before, $after, $timestamp, $sqlId] = $row;
                $kind = EventType::from($type);
                if (!isset($tables[$name]) || $kind === EventType::DDL
                    || ($kind === EventType::INSERT ? $before !== null : !is_array($before))
                    || ($kind === EventType::DELETE ? $after !== null : !is_array($after))
                    || ($sqlId !== null && (!is_int($sqlId) || !is_string($sql[$sqlId] ?? null)))) {
                    throw new \UnexpectedValueException('行镜像、表结构或 SQL 引用无效');
                }
                $schemas[$name] ??= SnapshotCodec::decodeTable(...$tables[$name]);
                $columns = $floats[$name] ??= self::floatingColumns($schemas[$name]);
                $rows[$i] = Event::dml($kind, $database, $name, $schemas[$name],
                    self::convertFloats($before, $columns, false),
                    self::convertFloats($after, $columns, false), $timestamp, $sqlId === null ? null : $sql[$sqlId]);
            }
        } catch (\Throwable $error) {
            throw new CheckpointException(CheckpointError::INVALID_XA, 'XA 准备段解码失败', $error);
        }
        return $end->withPreparedEvents($rows, $gtid);
    }

    private static function digest(string $xid, ?string $gtid, string $header, string $payload): string
    {
        $context = hash_init('sha256');
        hash_update($context, $xid . "\0" . $gtid . "\0" . $header);
        hash_update($context, $payload);
        return hash_final($context, true);
    }

    public static function forget(PDO $db, string $xid, bool $staging = false): void
    {
        $delete = $db->prepare('DELETE FROM cdc_xa_transaction WHERE xid = ?');
        $delete->execute([$xid]);
        if ($delete->rowCount() === 0 && $staging) {
            $delete = $db->prepare('INSERT INTO removed SELECT xid FROM inherited_xa WHERE xid = ?');
            $delete->execute([$xid]);
        }
        if ($delete->rowCount() !== 1) {
            throw new CheckpointException(CheckpointError::XA_NOT_FOUND, "缺少 XA PREPARE {$xid}");
        }
    }
}
