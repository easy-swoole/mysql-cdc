<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Transaction;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\QueryKind;
use EasySwoole\MysqlCdc\Exception\ViewChangeException;

/** @internal 只接受独立的 GTID → BEGIN → VIEW_CHANGE → COMMIT，不放宽其他事件的检查。 */
enum ViewChangeGroup
{
    case NONE;
    case GTID;
    case BEGUN;
    case WAITING_COMMIT;

    /** 心跳已排除。普通事务在 BEGIN 后出现其他事件即结束候选状态。 */
    public function accept(EventType $type, ?QueryKind $control): self
    {
        if ($this === self::WAITING_COMMIT && $control !== QueryKind::COMMIT) {
            throw new ViewChangeException('VIEW_CHANGE 后缺少独立的 COMMIT');
        }
        if ($type === EventType::VIEW_CHANGE) {
            if ($this !== self::BEGUN) {
                throw new ViewChangeException('VIEW_CHANGE 缺少独立的 GTID 和 BEGIN');
            }
            return self::WAITING_COMMIT;
        }
        if ($this === self::GTID && $control === QueryKind::BEGIN) {
            return self::BEGUN;
        }
        return self::NONE;
    }

    public function finish(): void
    {
        if ($this === self::WAITING_COMMIT) {
            throw new ViewChangeException('VIEW_CHANGE 后尚未收到 COMMIT');
        }
    }
}
