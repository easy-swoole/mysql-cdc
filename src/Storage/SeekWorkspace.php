<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use PDO;

/** @internal 演进期间只写工作库，发布期间只写正式库。删除标记遮蔽已结束的旧 XID。 */
final class SeekWorkspace
{
    public static function inherit(PDO $db, string $source): void
    {
        $db->prepare('ATTACH DATABASE ? AS original')->execute([$source]);
        $db->exec('CREATE TABLE removed (xid TEXT PRIMARY KEY NOT NULL)');
        $db->exec('CREATE TEMP VIEW inherited_xa AS
        SELECT * FROM original.cdc_xa_transaction AS x
        WHERE NOT EXISTS (SELECT 1 FROM main.removed WHERE xid = x.xid)');
    }

    public static function checkPrepare(PDO $db, string $xid): void
    {
        $exists = $db->prepare('SELECT 1 FROM inherited_xa WHERE xid = ?');
        $exists->execute([$xid]);
        if ($exists->fetchColumn()) {
            throw new CheckpointException(CheckpointError::XA_ALREADY_EXISTS,
                "重复 XA PREPARE {$xid}");
        }
    }

    public static function inherited(PDO $db, string $xid): ?array
    {
        $select = $db->prepare('SELECT * FROM inherited_xa WHERE xid = ?');
        $select->execute([$xid]);
        return $select->fetch(PDO::FETCH_ASSOC) ?: null;
    }

    public static function markRemoved(PDO $db, string $xid): bool
    {
        $mark = $db->prepare('INSERT INTO removed SELECT xid FROM inherited_xa WHERE xid = ?');
        $mark->execute([$xid]);
        return $mark->rowCount() === 1;
    }

    public static function attachCandidate(PDO $db, string $path): void
    {
        $db->prepare('ATTACH DATABASE ? AS candidate')->execute([$path]);
    }

    public static function header(PDO $db): string
    {
        return $db->query('SELECT schema_json FROM candidate.cdc_checkpoint WHERE id = 1')->fetchColumn();
    }

    /** 只在正式库的旧位置校验通过后，在同一事务内合并结构和待决分支。 */
    public static function merge(PDO $db): void
    {
        $db->exec('DELETE FROM main.cdc_schema');
        $db->exec('INSERT INTO main.cdc_schema SELECT * FROM candidate.cdc_schema ORDER BY rowid');
        $db->exec('DELETE FROM main.cdc_xa_transaction WHERE xid IN (SELECT xid FROM candidate.removed)');
        $db->exec('INSERT INTO main.cdc_xa_transaction SELECT * FROM candidate.cdc_xa_transaction ORDER BY rowid');
        $db->exec('INSERT INTO main.cdc_xa_chunk SELECT * FROM candidate.cdc_xa_chunk');
    }
}
