<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\Binlog\EventData;

final class Rotate implements EventData
{
    public function __construct(public readonly int|string $position, public readonly string $file)
    {
    }
}
