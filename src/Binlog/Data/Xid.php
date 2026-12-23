<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\AbstractInterface\EventDataInterface;


final class Xid implements EventDataInterface
{
    public function __construct(public readonly int|string $xid)
    {
    }
}
