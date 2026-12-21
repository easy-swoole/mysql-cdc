<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 启动只允许自动建立起点或严格续读。重置由 MysqlCdc::reset() 单独执行。 */
enum StartupMode
{
    case AUTO;
    case RESUME;
}
