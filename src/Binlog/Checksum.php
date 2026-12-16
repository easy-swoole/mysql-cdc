<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

enum Checksum: int
{
    case NONE = 0;
    case CRC32 = 1;
}
