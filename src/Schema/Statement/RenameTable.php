<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

/** @param list<array{TableName,TableName}> $pairs */
final class RenameTable implements DdlStatement
{
    public function __construct(
        public readonly array $pairs,
    ) {
    }

    public function isSingleTable(): bool
    {
        return count($this->pairs) === 1;
    }
}
