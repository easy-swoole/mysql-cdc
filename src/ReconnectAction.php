<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

enum ReconnectAction
{
    case RETRY;
    case NEXT;
    case STOP;
}
