<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use PDO;
use PDOStatement;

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

    /** 与当前组同事务建表，失败回滚后下次仍可正常初始化。NULL 遮蔽起点中的旧定义。 */
    public function tableWriter(): PDOStatement
    {
        $this->db->exec('CREATE TABLE IF NOT EXISTS main.cdc_schema_delta (
            table_name TEXT PRIMARY KEY NOT NULL, definition TEXT
        )');
        return $this->db->prepare('INSERT INTO main.cdc_schema_delta (table_name, definition) VALUES (?, ?)
            ON CONFLICT(table_name) DO UPDATE SET definition = excluded.definition');
    }

    private static function hasDelta(PDO $db, string $schema): bool
    {
        return (bool) $db->query("SELECT 1 FROM {$schema}.sqlite_master WHERE type = 'table' AND name = 'cdc_schema_delta'")
            ->fetchColumn();
    }

    /** 工作库不独立形成断点。只解码增量，表定义的顺序与发布时的 UPSERT 一致。 */
    public function stagedSchema(Checkpoint $old): array
    {
        $rows = self::hasDelta($this->db, 'main')
            ? $this->db->query('SELECT table_name, definition FROM main.cdc_schema_delta ORDER BY rowid') : [];
        $header = $this->db->query('SELECT schema_json FROM main.cdc_checkpoint WHERE id = 1')->fetchColumn();
        return SchemaStore::load($header, $rows, $old);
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

    /** 结构头和基表独立变化，继承或最终恢复原值的头无需重写。 */
    public static function header(PDO $db): ?string
    {
        $header = $db->query('SELECT c.schema_json FROM candidate.cdc_checkpoint c
            JOIN main.cdc_checkpoint m ON m.id = c.id WHERE c.schema_json <> m.schema_json')->fetchColumn();
        return $header === false ? null : $header;
    }

    /** 只在正式库的旧位置校验通过后，在同一事务内合并结构和待决分支。 */
    public static function merge(PDO $db): void
    {
        if (self::hasDelta($db, 'candidate')) {
            $db->exec('DELETE FROM main.cdc_schema WHERE table_name IN
                (SELECT table_name FROM candidate.cdc_schema_delta WHERE definition IS NULL)');
            $db->exec('INSERT INTO main.cdc_schema (table_name, definition)
                SELECT table_name, definition FROM candidate.cdc_schema_delta WHERE definition IS NOT NULL ORDER BY rowid
                ON CONFLICT(table_name) DO UPDATE SET definition = excluded.definition');
        }
        $db->exec('DELETE FROM main.cdc_xa_transaction WHERE xid IN (SELECT xid FROM candidate.removed)');
        $db->exec('INSERT INTO main.cdc_xa_transaction SELECT * FROM candidate.cdc_xa_transaction ORDER BY rowid');
        $db->exec('INSERT INTO main.cdc_xa_chunk SELECT * FROM candidate.cdc_xa_chunk');
    }
}
