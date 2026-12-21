<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Data\NamedRow;
use EasySwoole\MysqlCdc\Binlog\EventType as BinlogType;
use EasySwoole\MysqlCdc\Schema\Table;

/** 一行 DML 或一条 DDL。多表 DDL 通过 getSchemaChanges() 读取所有受影响的表。 */
final class Event
{
    /** @param list<SchemaChange> $schemaChanges */
    private function __construct(
        private readonly EventType $type,
        private readonly string $database,
        private readonly ?string $table,
        private readonly ?Table $schema,
        private readonly ?array $before,
        private readonly ?array $after,
        private readonly int $timestamp,
        private readonly ?string $sql,
        private readonly array $schemaChanges,
        /** @internal DDL 后的库默认排序规则，删库后为 null。 */
        public readonly ?string $databaseCollation,
    ) {
    }

    /** @internal */
    public static function row(NamedRow $row, ?string $sql): self
    {
        $type = match ($row->event->type) {
            BinlogType::WRITE_ROWS => EventType::INSERT,
            BinlogType::UPDATE_ROWS => EventType::UPDATE,
            BinlogType::DELETE_ROWS => EventType::DELETE,
        };
        return self::dml($type, $row->database, $row->table, $row->schema, $row->before, $row->after,
            $row->event->timestamp, $sql);
    }

    /** @internal 从行事件或 XA 准备段恢复一行。 */
    public static function dml(
        EventType $type, string $database, string $table, Table $schema,
        ?array $before, ?array $after, int $timestamp, ?string $sql,
    ): self {
        return new self($type, $database, $table, $schema, $before, $after, $timestamp, $sql, [], null);
    }

    /** @internal */
    public static function ddl(
        string $database, string $sql, int $timestamp, array $changes, ?string $collation, bool $singleTable,
    ): self {
        $single = $singleTable ? $changes[0] : null;
        return new self(EventType::DDL, $database, $single?->afterTable ?? $single?->beforeTable,
            $single?->afterSchema ?? $single?->beforeSchema, null, null, $timestamp, $sql, $changes, $collation);
    }

    public function getType(): EventType
    {
        return $this->type;
    }

    public function getDatabase(): string
    {
        return $this->database;
    }

    /** 库级和多表 DDL 返回 null，受影响的表见 getSchemaChanges()。 */
    public function getTable(): ?string
    {
        return $this->table;
    }

    public function getSchema(): ?Table
    {
        return $this->schema;
    }

    public function getPrimaryKey(): array
    {
        return $this->schema?->getPrimaryKey() ?? [];
    }

    public function getBefore(): ?array
    {
        return $this->before;
    }

    public function getAfter(): ?array
    {
        return $this->after;
    }

    /** 不适用的镜像返回 false，例如 INSERT 的前镜像。SQL NULL 计入已记录列。 */
    public function isBeforeImageComplete(): bool
    {
        return $this->before !== null && count($this->before) === count($this->schema->columns());
    }

    public function isAfterImageComplete(): bool
    {
        return $this->after !== null && count($this->after) === count($this->schema->columns());
    }

    /** @internal 缺少整侧镜像是 INSERT 和 DELETE 的正常语义。 */
    public function hasPartialImage(): bool
    {
        return ($this->before !== null && !$this->isBeforeImageComplete())
            || ($this->after !== null && !$this->isAfterImageComplete());
    }

    /** UPDATE 后镜像独有的字段也列入变更，缺失旧值时无法判断是否等值写入。 */
    public function getChangedColumns(): array
    {
        if ($this->type !== EventType::UPDATE) {
            return array_keys($this->after ?? $this->before ?? []);
        }
        $changed = [];
        foreach ($this->after as $name => $value) {
            if (!array_key_exists($name, $this->before) || $value !== $this->before[$name]) {
                $changed[] = $name;
            }
        }
        return $changed;
    }

    public function getTimestamp(): int
    {
        return $this->timestamp;
    }

    public function getSql(): ?string
    {
        return $this->sql;
    }

    /** @return list<SchemaChange> */
    public function getSchemaChanges(): array
    {
        return $this->schemaChanges;
    }
}
