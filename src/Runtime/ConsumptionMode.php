<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

/** @internal 由入口决定是否交付普通事务和恢复完整 XA 事件。 */
enum ConsumptionMode
{
    case SUBSCRIBE;
    case SEEK;
}
