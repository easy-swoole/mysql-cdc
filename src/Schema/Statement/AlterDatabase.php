<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

final class AlterDatabase implements DdlStatement
{
    public function __construct(
        public readonly ?string $database,
        public readonly CharsetOption $options,
    ) {
    }

    public function isSingleTable(): bool
    {
        return false;
    }
}
