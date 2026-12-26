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

    /** 只有空操作列表和纯二级索引操作可以直接复用原表。 */
    public function requiresDefinitionUpdate(): bool
    {
        foreach ($this->operations as $operation) {
            if (!in_array($operation->type, [
                AlterOperationType::ADD_INDEX, AlterOperationType::DROP_INDEX, AlterOperationType::RENAME_INDEX,
            ], true) || $operation->altersPrimaryKey()) {
                return true;
            }
        }
        return false;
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
