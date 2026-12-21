<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 日志段的结束方式。非事务表的修改可能在回滚后仍然生效。 */
enum TransactionStatus: string
{
    case COMMITTED = 'COMMITTED';
    case ROLLED_BACK = 'ROLLED_BACK';
}
