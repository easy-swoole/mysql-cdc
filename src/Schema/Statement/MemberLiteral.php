<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

/** HEX 字面量在获取最终字符集后解码。 */
final class MemberLiteral
{
    public function __construct(
        public readonly string $value,
        public readonly bool $hexadecimal,
    ) {
    }
}
