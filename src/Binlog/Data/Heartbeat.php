<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\Binlog\EventData;

final class Heartbeat implements EventData
{
    public function __construct(public readonly string $file)
    {
    }
}
