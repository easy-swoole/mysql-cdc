<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\Binlog\EventData;

final class Xid implements EventData
{
    public function __construct(public readonly int|string $xid)
    {
    }
}
