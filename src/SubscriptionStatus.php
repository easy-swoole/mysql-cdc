<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

enum SubscriptionStatus
{
    case IDLE;
    case CONNECTING;
    case INITIALIZING;
    case SUBSCRIBING;
    case PROCESSING;
    case RECONNECTING;
    case STOPPING;
}
