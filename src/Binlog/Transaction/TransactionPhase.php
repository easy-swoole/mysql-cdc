<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Transaction;

/** @internal 当前物理组的阶段。已准备的分支由工作库或正式库持有。 */
enum TransactionPhase
{
    case IDLE;
    case GROUP;
    case ACTIVE;
    case XA_ACTIVE;
    case XA_ENDED;
}
