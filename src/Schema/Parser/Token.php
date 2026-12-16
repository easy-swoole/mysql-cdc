<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

/** 原始字节与解码后的值分开保存，位置按源 SQL 的字节计数。 */
final class Token
{
    public function __construct(
        public readonly TokenType $type,
        public readonly string $raw,
        public readonly string $value,
        public readonly int $offset,
        public readonly string $leading = '',
    ) {
    }
}
