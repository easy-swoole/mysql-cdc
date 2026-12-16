<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Enum;

enum IndexType: string
{
    case BTREE = 'btree';
    case HASH = 'hash';
    case FULLTEXT = 'fulltext';
    case SPATIAL = 'spatial';
}
