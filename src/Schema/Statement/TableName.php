<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

final class TableName
{
    public function __construct(
        public readonly ?string $database,
        public readonly string $name,
    ) {
    }
}
