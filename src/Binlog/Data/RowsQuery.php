<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\Binlog\EventData;

final class RowsQuery implements EventData
{
    public function __construct(public readonly string $sql)
    {
    }
}
