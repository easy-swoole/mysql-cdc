<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Schema\Builder\SchemaApplier;
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\SchemaChange;

/** 仅管理当前消费位点的内存结构。默认保留库表名大小写。 */
final class SchemaRepository
{
    /** @var array<string,array<string,Table>> */
    private array $tables = [];
    private array $collations = [];
    /** @var array<string,array<string,true>> */
    private array $views = [];

    /** 只有源实例 lower_case_table_names=1 时才启用小写存储。 */
    public function __construct(private readonly bool $lowerCaseTableNames = false)
    {
    }

    private function normalize(string $name): string
    {
        return IdentifierCase::databaseOrTable($name, $this->lowerCaseTableNames);
    }

    public static function fromCheckpoint(Checkpoint $checkpoint): self
    {
        $mode = $checkpoint->lowerCaseTableNames;
        if ($mode !== 0 && $mode !== 1) {
            throw new SchemaException("暂不支持 lower_case_table_names={$mode} 的库表名规则");
        }
        $repository = new self($mode === 1);
        if (($checkpoint->schemaMetadata['dropped'] ?? false) === true && !$checkpoint->tables) {
            return $repository;
        }
        $repository->load($checkpoint->database, $checkpoint->tables, $checkpoint->schemaMetadata);
        return $repository;
    }

    public function load(string $database, array $tables, array $metadata): void
    {
        $database = $this->normalize($database);
        if (!isset($metadata['collation'])) {
            throw new SchemaException("快照缺少库默认排序规则：{$database}");
        }
        $loaded = [];
        foreach ($tables as $name => $columns) {
            $definition = $metadata['tables'][$name] ?? throw new SchemaException("快照缺少表定义：{$database}.{$name}");
            $name = $this->normalize((string) $name);
            if (isset($loaded[$name])) {
                throw new SchemaException("载入结构时表名冲突：{$database}.{$name}");
            }
            $loaded[$name] = SnapshotCodec::decodeTable($columns, $definition);
        }
        $views = [];
        if (array_key_exists('views', $metadata) && !is_array($metadata['views'])) {
            throw new SchemaException("快照的视图名称集合无效：{$database}");
        }
        // 数字视图名可能在 PHP 中成为整数键，按成员值识别名称集合。
        foreach ($metadata['views'] ?? [] as $name => $present) {
            if ($present !== true) {
                throw new SchemaException("快照的视图名称标记无效：{$database}.{$name}");
            }
            $name = $this->normalize((string) $name);
            if (isset($loaded[$name])) {
                throw new SchemaException("载入结构时表和视图重名：{$database}.{$name}");
            }
            $views[$name] = true;
        }
        $this->views[$database] = $views;
        $this->tables[$database] = $loaded;
        $this->collations[$database] = $metadata['collation'];
    }

    /** @return array<string,Table> 只复制映射，结构对象不可变。 */
    public function tables(string $database): array
    {
        return $this->tables[$this->normalize($database)] ?? [];
    }

    /** @internal 视图共享基表的名称空间，但不占用列定义。 */
    public function views(string $database): array
    {
        return $this->views[$this->normalize($database)] ?? [];
    }

    /** @internal 只冻结本次确认的库级状态，基表定义由增量变化单独写入。 */
    public function databaseMetadata(string $database): array
    {
        $database = $this->normalize($database);
        if (!isset($this->tables[$database])) {
            return ['dropped' => true];
        }
        $metadata = ['collation' => $this->collations[$database] ?? 'utf8mb4_0900_ai_ci'];
        if (!empty($this->views[$database])) {
            $metadata['views'] = $this->views[$database];
        }
        return $metadata;
    }

    public function databaseCollation(string $database): ?string
    {
        return $this->collations[$this->normalize($database)] ?? null;
    }

    public function hasTable(string $database, string $name): bool
    {
        return isset($this->tables[$this->normalize($database)][$this->normalize($name)]);
    }

    public function getTable(string $database, string $name): Table
    {
        return $this->tables[$this->normalize($database)][$this->normalize($name)] ?? throw new SchemaException("表不存在：{$database}.{$name}");
    }

    /**
     * 一条 DDL 只发布一次。解析失败时不改变已有对象或库表映射。
     * @param int|null $serverVersion 事件源版本号，如 80413。遇到版本条件时必须提供。
     * @param string $sqlMode 事件发生时的会话 SQL_MODE，逗号分隔。
     */
    public function apply(
        string $database, string $sql, ?int $serverVersion = null, string $sqlMode = '',
        DdlDefaults $defaults = new DdlDefaults(),
    ): void {
        $this->applyStatement($database, DdlParser::parse($sql, $serverVersion, $sqlMode), $defaults);
    }

    /** @return list<SchemaChange> 整条语句成功后按执行顺序发布。 */
    public function applyStatement(
        string $database, DdlStatementInterface $statement, DdlDefaults $defaults = new DdlDefaults(),
    ): array {
        $applier = new SchemaApplier(new SchemaContext($database, $this->lowerCaseTableNames), $defaults);
        [$this->tables, $this->collations, $changes, $this->views] =
            $applier->apply($statement, $this->tables, $this->collations, $this->views);
        return $changes;
    }

    /** 导出指定库的有序列和主键，供后续与消费位点一起保存。 */
    public function snapshot(string $database): array
    {
        $database = $this->normalize($database);
        $tables = $this->tables[$database] ?? throw new SchemaException("数据库不存在：{$database}");
        $metadata = $this->databaseMetadata($database);
        $snapshot = SnapshotCodec::encode($tables, $metadata['collation']);
        $snapshot['metadata'] += $metadata;
        return $snapshot;
    }
}
