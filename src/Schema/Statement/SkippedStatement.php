<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

final class SkippedStatement implements DdlStatement
{
    public function isSingleTable(): bool
    {
        return false;
    }
}
