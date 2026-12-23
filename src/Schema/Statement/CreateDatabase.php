<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;

final class CreateDatabase implements DdlStatementInterface
{
    public function __construct(
        public readonly string $database,
        public readonly CharsetOption $options,
        public readonly bool $optional = false,
    ) {
    }

    public function isSingleTable(): bool
    {
        return false;
    }
}
