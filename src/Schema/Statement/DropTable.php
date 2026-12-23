<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;

/** @param list<TableName> $tables */
final class DropTable implements DdlStatementInterface
{
    public function __construct(
        public readonly array $tables,
        public readonly bool $optional = false,
    ) {
    }

    public function isSingleTable(): bool
    {
        return count($this->tables) === 1;
    }
}
