<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

final class SchemaException extends \RuntimeException
{
    /** sqlOffset 是从 0 开始的原始 SQL 字节位置，无法定位时为 null。 */
    public function __construct(
        string $message = '',
        int $code = 0,
        ?\Throwable $previous = null,
        public readonly ?int $sqlOffset = null,
    ) {
        parent::__construct($message, $code, $previous);
    }
}
