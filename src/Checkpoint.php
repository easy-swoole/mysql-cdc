<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 同一订阅的下一读取位点及该位点的有序表结构。 */
final class Checkpoint
{
    /** 以下时间均为 Unix 秒。 */
    public readonly int $createdAt;
    public readonly int $updatedAt;

    /** @param array<string, list<array<string, mixed>>> $tables 按表名索引，列按定义顺序排列。 */
    public function __construct(
        public readonly string $serverUuid,
        public readonly string $database,
        public readonly string $file,
        public readonly int $position,
        public readonly array $tables,
        /** 表默认排序规则、有序主键、库默认排序规则及视图名称集合。 */
        public readonly array $schemaMetadata,
        /** 源端 lower_case_table_names 的原始值。 */
        public readonly int $lowerCaseTableNames,
        ?int $createdAt = null,
        ?int $updatedAt = null,
        /** 最近确认的源端事务时间，首次采集时为空。 */
        public readonly ?int $eventTimestamp = null,
        /** 最近确认的日志组标识，仅供诊断。匿名事务或未知起点为 null。 */
        public readonly ?string $lastGtid = null,
        /** null 表示文件模式，空字符串表示 GTID 模式的空集。 */
        public readonly ?string $gtidSet = null,
        /** @var null|array{host:string,port:int} 最后确认的配置地址，不含凭证。 */
        public readonly ?array $sourceAddress = null,
    ) {
        $this->createdAt = $createdAt ?? time();
        $this->updatedAt = $updatedAt ?? $this->createdAt;
        if ($file === '' || !BinlogPosition::isValidOffset($position)) {
            throw new \InvalidArgumentException('位点超出 COM_BINLOG_DUMP 支持范围');
        }
    }
}
