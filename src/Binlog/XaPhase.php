<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

/** @internal PREPARE 和 ROLLBACK 只更新本地状态，不交付业务回调。 */
enum XaPhase
{
    case PREPARE;
    case ONE_PHASE;
    case COMMIT;
    case ROLLBACK;
}
