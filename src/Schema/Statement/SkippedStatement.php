<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;

final class SkippedStatement implements DdlStatementInterface
{
    public function isSingleTable(): bool
    {
        return false;
    }
}
