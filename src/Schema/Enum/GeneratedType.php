<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Enum;

enum GeneratedType: string
{
    case VIRTUAL = 'virtual';
    case STORED = 'stored';
}
