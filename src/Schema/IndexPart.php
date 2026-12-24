<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

/** 函数索引以空列名占位，方向随成员保留。 */
final class IndexPart
{
    public function __construct(
        public readonly ?string $column,
        public readonly ?int $prefixLength = null,
        public readonly bool $descending = false,
    ) {
    }

    public function isFullColumn(): bool
    {
        return $this->column !== null && $this->prefixLength === null;
    }
}
