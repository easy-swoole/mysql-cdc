<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

/** ALTER 主表的分区与另一张非分区表交换数据。 */
final class PartitionExchange
{
    public function __construct(
        public readonly string $partition,
        public readonly TableName $table,
    ) {
    }
}
