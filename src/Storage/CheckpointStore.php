<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\Checkpoint;
use PDO;

/** 一个 SQLite 文件对应一个订阅。首次快照以一行原子写入，禁止覆盖已有断点。 */
final class CheckpointStore
{
    private const SCHEMA_VERSION = 2;

    private PDO $db;

    public function __construct(string $path)
    {
        if ($path === '' || $path === ':memory:') {
            throw new \InvalidArgumentException('sqlitePath 需要指定持久化文件路径');
        }
        $this->db = new PDO('sqlite:' . $path, null, null, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
        $this->db->exec('CREATE TABLE IF NOT EXISTS cdc_checkpoint (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            server_uuid TEXT NOT NULL,
            db_name TEXT NOT NULL,
            binlog_file TEXT NOT NULL,
            binlog_position INTEGER NOT NULL,
            schema_json TEXT NOT NULL
        )');
    }

    public function load(): ?Checkpoint
    {
        $row = $this->db->query('SELECT * FROM cdc_checkpoint WHERE id = 1')->fetch(PDO::FETCH_ASSOC);
        if ($row === false) {
            return null;
        }
        $schema = json_decode($row['schema_json'], true, 512, JSON_THROW_ON_ERROR);
        if (($schema['version'] ?? null) !== self::SCHEMA_VERSION
            || !isset($schema['tables'], $schema['metadata'], $schema['lowerCaseTableNames'])) {
            throw new \RuntimeException('断点结构不完整或格式不支持');
        }
        return new Checkpoint(
            $row['server_uuid'],
            $row['db_name'],
            $row['binlog_file'],
            (int) $row['binlog_position'],
            $schema['tables'],
            $schema['metadata'],
            $schema['lowerCaseTableNames'],
        );
    }

    public function initialize(Checkpoint $checkpoint): void
    {
        $statement = $this->db->prepare('INSERT INTO cdc_checkpoint
            (id, server_uuid, db_name, binlog_file, binlog_position, schema_json)
            VALUES (1, ?, ?, ?, ?, ?)');
        $statement->execute([
            $checkpoint->serverUuid,
            $checkpoint->database,
            $checkpoint->file,
            $checkpoint->position,
            json_encode([
                'version' => self::SCHEMA_VERSION,
                'lowerCaseTableNames' => $checkpoint->lowerCaseTableNames,
                'tables' => $checkpoint->tables,
                'metadata' => $checkpoint->schemaMetadata,
            ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE),
        ]);
    }
}
