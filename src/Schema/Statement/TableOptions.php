<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

final class TableOptions extends CharsetOption
{
    public function __construct(
        ?string $charset = null,
        ?string $collation = null,
        public readonly ?string $engine = null,
    ) {
        parent::__construct($charset, $collation);
    }

    public function affectsDefinition(): bool
    {
        return $this->charset !== null || $this->collation !== null || $this->engine !== null;
    }
}
