<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

final class TruncateTable implements DdlStatement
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
