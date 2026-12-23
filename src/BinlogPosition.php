<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 同一源的一处日志边界。 */
final class BinlogPosition
{
    public function __construct(public readonly string $file, public readonly int $position, public readonly ?string $serverUuid = null)
    {
    }
}
