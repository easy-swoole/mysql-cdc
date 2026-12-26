<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType as Op;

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

    /** 仅改名、二级索引及不影响历史定义的选项复用原表。 */
    public function requiresDefinitionUpdate(): bool
    {
        foreach ($this->operations as $operation) {
            $rebuild = match ($operation->type) {
                Op::ADD_INDEX, Op::DROP_INDEX, Op::DROP_CONSTRAINT => $operation->altersPrimaryKey(),
                Op::RENAME_INDEX, Op::RENAME_TABLE, Op::ADD_FOREIGN_KEY => false,
                Op::TABLE_OPTIONS => $operation->subject->affectsDefinition(),
                default => true,
            };
            if ($rebuild) {
                return true;
            }
        }
        return false;
    }

    /** 同一 ALTER 只有最后一个改名目标生效。 */
    public function renameTarget(): ?TableName
    {
        for ($i = count($this->operations) - 1; $i >= 0; --$i) {
            if ($this->operations[$i]->type === Op::RENAME_TABLE) {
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
