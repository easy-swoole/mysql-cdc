<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

class CharsetOption
{
    public function __construct(
        public readonly ?string $charset = null,
        public readonly ?string $collation = null,
    ) {
    }
}
