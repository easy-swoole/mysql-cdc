<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use PDO;

/** @internal 演进期间只写工作库，发布期间只写正式库。删除标记遮蔽已结束的旧 XID。 */
final class SeekWorkspace
{
    public function __construct(private readonly PDO $db)
    {
    }

    public static function inherit(PDO $db, string $source): void
    {
        $db->prepare('ATTACH DATABASE ? AS original')->execute([$source]);
        $db->exec('CREATE TABLE cdc_checkpoint AS SELECT * FROM original.cdc_checkpoint');
        $db->exec('CREATE TABLE removed (xid TEXT PRIMARY KEY NOT NULL)');
        $db->exec('CREATE TEMP VIEW inherited_xa AS
        SELECT * FROM original.cdc_xa_transaction AS x
        WHERE NOT EXISTS (SELECT 1 FROM main.removed WHERE xid = x.xid)');
    }

    public function hasSchema(): bool
    {
        return (bool) $this->db->query("SELECT 1 FROM main.sqlite_master WHERE type = 'table' AND name = 'cdc_schema'")
            ->fetchColumn();
    }

    /** 首条需要写结构的 DDL 与复制在同一事务内，失败时连建表一起撤回。 */
    public function ensureSchema(): void
    {
        if ($this->hasSchema()) {
            return;
        }
        SchemaStore::create($this->db);
        $this->db->exec('INSERT INTO main.cdc_schema SELECT * FROM original.cdc_schema ORDER BY rowid');
    }

    public function checkPrepare(string $xid): void
    {
        $exists = $this->db->prepare('SELECT 1 FROM inherited_xa WHERE xid = ?');
        $exists->execute([$xid]);
        if ($exists->fetchColumn()) {
            throw new CheckpointException(CheckpointError::XA_ALREADY_EXISTS,
                "重复 XA PREPARE {$xid}");
        }
    }

    public function inherited(string $xid): ?array
    {
        $select = $this->db->prepare('SELECT * FROM inherited_xa WHERE xid = ?');
        $select->execute([$xid]);
        return $select->fetch(PDO::FETCH_ASSOC) ?: null;
    }

    public function markRemoved(string $xid): bool
    {
        $mark = $this->db->prepare('INSERT INTO removed SELECT xid FROM inherited_xa WHERE xid = ?');
        $mark->execute([$xid]);
        return $mark->rowCount() === 1;
    }

    public static function attachCandidate(PDO $db, string $path): void
    {
        $db->prepare('ATTACH DATABASE ? AS candidate')->execute([$path]);
    }

    /** 没有结构表表示未改动。已建表但零行表示已删空，仍需发布。 */
    public static function header(PDO $db): ?string
    {
        if (!$db->query("SELECT 1 FROM candidate.sqlite_master WHERE type = 'table' AND name = 'cdc_schema'")->fetchColumn()) {
            return null;
        }
        return $db->query('SELECT schema_json FROM candidate.cdc_checkpoint WHERE id = 1')->fetchColumn();
    }

    /** 只在正式库的旧位置校验通过后，在同一事务内合并结构和待决分支。 */
    public static function merge(PDO $db, bool $replaceSchema): void
    {
        if ($replaceSchema) {
            $db->exec('DELETE FROM main.cdc_schema');
            $db->exec('INSERT INTO main.cdc_schema SELECT * FROM candidate.cdc_schema ORDER BY rowid');
        }
        $db->exec('DELETE FROM main.cdc_xa_transaction WHERE xid IN (SELECT xid FROM candidate.removed)');
        $db->exec('INSERT INTO main.cdc_xa_transaction SELECT * FROM candidate.cdc_xa_transaction ORDER BY rowid');
        $db->exec('INSERT INTO main.cdc_xa_chunk SELECT * FROM candidate.cdc_xa_chunk');
    }
}
