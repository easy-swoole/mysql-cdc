<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

/** @internal 只有独立的两阶段结束段需要恢复并清除准备记录。 */
enum XaPhase
{
    case PREPARE;
    case ONE_PHASE;
    case COMMIT;
    case ROLLBACK;
    case DIRECT_ROLLBACK;

    public function usesPreparedBranch(): bool
    {
        return $this === self::COMMIT || $this === self::ROLLBACK;
    }
}
