<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 每次启动单独指定，避免重启时意外丢弃积压事件。 */
enum StartupMode
{
    case AUTO;
    case RESUME;
    case RESET;
}
