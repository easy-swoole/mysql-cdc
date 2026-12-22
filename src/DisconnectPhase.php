<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

enum DisconnectPhase
{
    case CONNECT;
    case INITIALIZE;
    case SUBSCRIBE;
}
