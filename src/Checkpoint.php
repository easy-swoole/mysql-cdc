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
        /** 表默认排序规则、有序索引及数据库默认排序规则。 */
        public readonly array $schemaMetadata,
        /** 源端 lower_case_table_names 的原始值。 */
        public readonly int $lowerCaseTableNames,
        ?int $createdAt = null,
        ?int $updatedAt = null,
        /** 最近确认的源端事务时间，首次采集时为空。 */
        public readonly ?int $eventTimestamp = null,
        /** 当前文件至断点的事件链摘要，文件起点 4 由格式描述标识。 */
        public readonly ?string $historyDigest = null,
        /** 最近确认的日志组标识，仅供诊断。匿名事务或未知起点为 null。 */
        public readonly ?string $lastGtid = null,
    ) {
        $this->createdAt = $createdAt ?? time();
        $this->updatedAt = $updatedAt ?? $this->createdAt;
        if ($file === '' || $position < 4 || $position > 0xffffffff) {
            throw new \InvalidArgumentException('位点超出 COM_BINLOG_DUMP 支持范围');
        }
    }
}
