<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;

final class DropDatabase implements DdlStatementInterface
{
    public function __construct(
        public readonly string $database,
        public readonly bool $optional = false,
    ) {
    }

    public function isSingleTable(): bool
    {
        return false;
    }
}
