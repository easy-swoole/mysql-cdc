<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Buffer\EventCodec;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;
use PDO;

/** @internal 分支头、块和断点的写入由 CheckpointStore 的同一事务保护。 */
final class XaStore
{
    private const VERSION = 7;
    // 版本、准备时间、行数、块数、总字节数、分支摘要。
    private const HEADER_SIZE = 21 + 32;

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
        $db->exec('CREATE TABLE cdc_xa_chunk (
            xid TEXT NOT NULL,
            sequence INTEGER NOT NULL,
            payload BLOB NOT NULL,
            PRIMARY KEY (xid, sequence)
        ) WITHOUT ROWID');
        // 终态确认、人工删除和跳转发布均通过删除头记录清理相应块。
        $db->exec('CREATE TRIGGER cdc_xa_delete AFTER DELETE ON cdc_xa_transaction
            BEGIN DELETE FROM cdc_xa_chunk WHERE xid = OLD.xid; END');
    }

    private static function digest(
        string $xid, ?string $gtid, string $file, int $start, int $end,
    ): \HashContext {
        $hash = hash_init('sha256');
        hash_update($hash, serialize([$xid, $gtid, $file, $start, $end]));
        return $hash;
    }

    public static function prepare(PDO $db, Transaction $tx): void
    {
        $xid = $tx->getXaId();
        $gtid = $tx->getGtid();
        $file = $tx->getBinlogFile();
        $start = $tx->getStartPosition();
        $end = $tx->getEndPosition();
        // 先保留 XID，重复时不得触碰原有块。头部填充完成前事务不可见。
        $insert = $db->prepare('INSERT INTO cdc_xa_transaction
            (xid, prepare_gtid, binlog_file, binlog_position, binlog_start, payload)
            VALUES (?, ?, ?, ?, ?, zeroblob(0)) ON CONFLICT(xid) DO NOTHING');
        $insert->execute([$xid, $gtid, $file, $end, $start]);
        if ($insert->rowCount() !== 1) {
            throw new CheckpointException(CheckpointError::XA_ALREADY_EXISTS, "重复 XA PREPARE {$xid}");
        }
        $hash = self::digest($xid, $gtid, $file, $start, $end);
        $bytes = self::HEADER_SIZE;
        $sequence = 0;
        $put = $db->prepare('INSERT INTO cdc_xa_chunk (xid, sequence, payload) VALUES (?, ?, ?)');
        $put->bindValue(1, $xid);
        foreach ($tx->getEvents()->blocks() as $block) {
            $put->bindValue(2, $sequence++, PDO::PARAM_INT);
            $put->bindValue(3, $block, PDO::PARAM_LOB);
            $put->execute();
            $bytes += strlen($block);
            hash_update($hash, $block);
        }
        $header = pack('CNNNP', self::VERSION, $tx->getTimestamp(), $tx->getEventCount(), $sequence, $bytes);
        hash_update($hash, $header);
        $save = $db->prepare('UPDATE cdc_xa_transaction SET payload = ? WHERE xid = ?');
        $save->bindValue(1, $header . hash_final($hash, true), PDO::PARAM_LOB);
        $save->bindValue(2, $xid);
        $save->execute();
    }

    /** 监控只读固定长度头部，不读取块。 */
    public static function pending(PDO $db): array
    {
        $result = [];
        $query = $db->query('SELECT xid, prepare_gtid, binlog_file, binlog_position, payload
            FROM cdc_xa_transaction ORDER BY rowid');
        while ($row = $query->fetch(PDO::FETCH_ASSOC)) {
            $info = self::header($row['payload']);
            unset($row['payload'], $info['chunk_count']);
            $result[] = $row + $info;
        }
        return $result;
    }

    private static function header(string $payload): array
    {
        if (strlen($payload) !== self::HEADER_SIZE || ord($payload[0]) !== self::VERSION) {
            throw new CheckpointException(CheckpointError::INVALID_XA, 'XA 准备段格式不支持或头部不完整');
        }
        return unpack('Cversion/Nprepared_at/Nevent_count/Nchunk_count/Ppayload_bytes', $payload);
    }

    public static function restore(
        PDO $db, Transaction $end, ?EventBuffer $events, ?TransactionLimits $limits = null,
        bool $allowPartialRowImages = false, ?SeekWorkspace $workspace = null,
    ): Transaction {
        $xid = $end->getXaId();
        $select = $db->prepare('SELECT * FROM main.cdc_xa_transaction WHERE xid = ?');
        $select->execute([$xid]);
        $record = $select->fetch(PDO::FETCH_ASSOC);
        $select->closeCursor();
        $source = 'main';
        if (!$record && $workspace !== null) {
            $record = $workspace->inherited($xid);
            $source = 'original';
        }
        if (!$record) {
            throw new CheckpointException(CheckpointError::XA_NOT_FOUND,
                "缺少 XA PREPARE {$xid}，可能早于订阅起点或待决记录已丢失");
        }
        $header = $record['payload'];
        $info = self::header($header);
        $file = $record['binlog_file'];
        $start = $record['binlog_start'];
        $gtid = $record['prepare_gtid'];
        $limits?->checkBytes($file, $start, $gtid, $record['binlog_position']);
        $limits?->checkEvents($file, $start, $gtid, $info['event_count']);
        // 旧 XID 结束后可以在工作库重用。块的来源必须和本次命中的头一致。
        $read = $db->prepare("SELECT sequence, payload FROM {$source}.cdc_xa_chunk WHERE xid = ? ORDER BY sequence");
        $read->execute([$xid]);
        $hash = self::digest($xid, $gtid, $file, $start, $record['binlog_position']);
        $bytes = self::HEADER_SIZE;
        $sequence = $count = 0;
        $partial = null;
        $sourceSql = null;
        $decoder = new EventCodec();
        while ($row = $read->fetch(PDO::FETCH_ASSOC)) {
            if ($row['sequence'] !== $sequence++ || $sequence > $info['chunk_count']) {
                throw new CheckpointException(CheckpointError::INVALID_XA, "XA 事件块序号不连续：{$xid}");
            }
            $bytes += strlen($row['payload']);
            hash_update($hash, $row['payload']);
            try {
                $decoded = $decoder->decode($row['payload'], previous: $sourceSql);
                $sourceSql = $decoded[array_key_last($decoded)]->source();
            } catch (\Throwable $error) {
                throw new CheckpointException(CheckpointError::INVALID_XA, "XA 事件块解码失败：{$xid}", $error);
            }
            // 镜像策略可能在 PREPARE 后改变。先记录首个缺列位置，整段校验失败优先报告损坏。
            if (!$allowPartialRowImages && $partial === null) {
                foreach ($decoded as $event) {
                    if ($event->hasPartialImage()) {
                        $partial = "{$event->getDatabase()}.{$event->getTable()}";
                        break;
                    }
                }
                unset($event);
            }
            $count += count($decoded);
            if ($partial === null) {
                $events?->appendDecodedBlock($row['payload'], $decoded);
            }
            unset($decoded);
        }
        hash_update($hash, substr($header, 0, -32));
        if ($sequence !== $info['chunk_count'] || $count !== $info['event_count'] || $bytes !== $info['payload_bytes']
            || !hash_equals(substr($header, -32), hash_final($hash, true))) {
            throw new CheckpointException(CheckpointError::INVALID_XA, "XA 准备段校验失败：{$xid}");
        }
        if ($partial !== null) {
            throw new BinlogException("{$end->getBinlogFile()}:{$end->getEndPosition()} {$partial} 行镜像不完整");
        }
        return $events === null ? $end : $end->withPreparedEvents($events->finish(), $gtid);
    }

    public static function forget(PDO $db, string $xid, ?SeekWorkspace $workspace = null): void
    {
        $delete = $db->prepare('DELETE FROM cdc_xa_transaction WHERE xid = ?');
        $delete->execute([$xid]);
        if ($delete->rowCount() !== 1 && !$workspace?->markRemoved($xid)) {
            throw new CheckpointException(CheckpointError::XA_NOT_FOUND, "缺少 XA PREPARE {$xid}");
        }
    }
}
