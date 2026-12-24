<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Transaction;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\QueryKind;
use EasySwoole\MysqlCdc\Exception\BootstrapException;

/** @internal 只接受独立的 GTID → BEGIN → VIEW_CHANGE → COMMIT，不放宽其他事件的检查。 */
final class ViewChangeGroup
{
    private bool $gtid = false;
    private bool $begun = false;
    private bool $waitingCommit = false;

    /** 调用方已排除心跳。返回 true 仅表示本条是允许出现的 VIEW_CHANGE。 */
    public function accept(Event $event, ?QueryKind $control): bool
    {
        $type = $event->type;
        if ($this->waitingCommit && $control !== QueryKind::COMMIT) {
            throw new BootstrapException('VIEW_CHANGE 后缺少独立的 COMMIT');
        }
        $this->waitingCommit = $type === EventType::VIEW_CHANGE;
        if ($this->waitingCommit && !$this->begun) {
            throw new BootstrapException('VIEW_CHANGE 缺少独立的 GTID 和 BEGIN');
        }
        $this->begun = $this->gtid && $control === QueryKind::BEGIN;
        $this->gtid = $type->isNamedGtid();
        return $this->waitingCommit;
    }

    public function finish(): void
    {
        if ($this->waitingCommit) {
            throw new BootstrapException('采集边界截断了视图变更事务');
        }
    }
}
