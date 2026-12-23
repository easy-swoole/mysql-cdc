<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;

final class TruncateTable implements DdlStatementInterface
{
    public function __construct(
        public readonly TableName $table,
    ) {
    }

    public function isSingleTable(): bool
    {
        return true;
    }
}
