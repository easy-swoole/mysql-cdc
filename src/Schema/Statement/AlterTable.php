<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;

/** @param list<AlterOperation> $operations */
final class AlterTable implements DdlStatementInterface
{
    public function __construct(
        public readonly TableName $table,
        public readonly array $operations,
        public readonly bool $optional = false,
        public readonly ?PartitionExchange $exchange = null,
        public readonly ?PartitionMaintenance $maintenance = null,
    ) {
    }

    /** 同一 ALTER 只有最后一个改名目标生效。 */
    public function renameTarget(): ?TableName
    {
        for ($i = count($this->operations) - 1; $i >= 0; --$i) {
            if ($this->operations[$i]->type === AlterOperationType::RENAME_TABLE) {
                return $this->operations[$i]->subject;
            }
        }
        return null;
    }

    public function isSingleTable(): bool
    {
        return $this->exchange === null;
    }
}
