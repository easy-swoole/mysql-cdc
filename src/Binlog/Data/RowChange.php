<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

/** 单行的前后镜像，键为从 0 开始的表列序号。未记录的列没有对应键，SQL NULL 保留为 null。 */
final class RowChange
{
    public function __construct(
        public readonly ?array $before,
        public readonly ?array $after,
        /** @internal 非空 ENUM 和 SET 的原始数值，按物理列号保存。 */
        public readonly array $beforeMembers = [],
        public readonly array $afterMembers = [],
    ) {
    }
}
