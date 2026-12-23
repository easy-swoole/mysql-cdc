<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;

/** @param list<AlterOperation> $operations */
final class CreateTable implements DdlStatementInterface
{
    public function __construct(
        public readonly TableName $table,
        public readonly array $operations,
        public readonly TableOptions $options,
        public readonly bool $optional = false,
        public readonly ?TableName $like = null,
    ) {
    }

    public function isSingleTable(): bool
    {
        return true;
    }
}
