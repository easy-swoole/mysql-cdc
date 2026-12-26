<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Transaction;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\GroupLength;
use EasySwoole\MysqlCdc\Binlog\QueryKind;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Event as ChangeEvent;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\TransactionStatus;

/** @internal 每条流独占。仅返回物理组的终态，不持有事件、表结构或消费进度。 */
final class TransactionBoundary
{
    private TransactionPhase $phase = TransactionPhase::IDLE;
    private ViewChangeGroup $view = ViewChangeGroup::NONE;
    private ?string $xaId = null;
    private ?int $expectedEnd = null;
    private bool $hasDdl = false;

    /** 已通过物理位置范围和组头跨度检查的声明末尾。 */
    public function declaredEnd(): ?int
    {
        return $this->expectedEnd;
    }

    public function inXa(): bool
    {
        return $this->xaId !== null;
    }

    public function finish(): void
    {
        $this->view->finish();
        if ($this->phase !== TransactionPhase::IDLE) {
            $phase = $this->phase === TransactionPhase::ACTIVE ? 'BEGIN' : $this->phase->name;
            throw new BinlogException("事务尚未结束，阶段 {$phase}，无法确认消费位点");
        }
    }

    public function accept(
        Event $event, string $file, QueryKind|XaCommand|ChangeEvent|null $control = null,
    ): TransactionStatus|XaPhase|null {
        $type = $event->type;
        if ($type->isHeartbeat()) {
            return null;
        }
        $kind = $control instanceof QueryKind ? $control : null;
        if ($type->isGroupHeader()) {
            $this->finish();
            $this->phase = TransactionPhase::GROUP;
            $this->expectedEnd = GroupLength::declaredEnd($event, $file);
            $this->view = $type->isNamedGtid() ? ViewChangeGroup::GTID : ViewChangeGroup::NONE;
        } elseif ($this->view !== ViewChangeGroup::NONE || $type === EventType::VIEW_CHANGE) {
            $this->view = $this->view->accept($type, $kind);
        }
        if ($control instanceof ChangeEvent || $control === QueryKind::VIEW_NAMES) {
            // 只记录已应用到本订阅的结构变化，不持有事件或历史表。
            $this->hasDdl = true;
            $control = null;
        }
        $end = $this->advance($event, $control);
        $closed = $end !== null;
        // 内部事件共享外层位置，只有最后一条能闭合该组。
        if ($event->payloadLast !== null && $event->payloadLast !== $closed) {
            throw new BinlogException("压缩载荷事务边界无效：{$type->name}");
        }
        // 载荷的外层物理跨度已在展开前检查，内部事件只判定事务语义。
        if ($event->payloadLast === null && $this->expectedEnd !== null) {
            GroupLength::check($event, $file, $this->expectedEnd, $closed, $kind);
        }
        if ($closed) {
            if ($end === TransactionStatus::ROLLED_BACK && $this->hasDdl) {
                throw new BinlogException('含 DDL 的事务回滚，无法继续使用临时结构');
            }
            $this->hasDdl = false;
            $this->phase = TransactionPhase::IDLE;
            $this->expectedEnd = $this->xaId = null;
        }
        return $end;
    }

    private function advance(Event $event, QueryKind|XaCommand|null $control): TransactionStatus|XaPhase|null
    {
        $type = $event->type;
        if ($type === EventType::QUERY) {
            return $this->query($control);
        }
        if ($type === EventType::TABLE_MAP || $type === EventType::ROWS_QUERY || $type->isRows()) {
            $this->requireActive($type->name);
        } elseif ($type === EventType::XID) {
            if ($this->phase !== TransactionPhase::ACTIVE) {
                throw new BinlogException('XID 缺少普通事务 BEGIN');
            }
            return TransactionStatus::COMMITTED;
        } elseif ($type === EventType::XA_PREPARE) {
            if ($this->phase !== TransactionPhase::XA_ENDED || $event->data->xaId !== $this->xaId) {
                throw new BinlogException('XA_PREPARE 与当前分支不匹配');
            }
            return $event->data->onePhase ? XaPhase::ONE_PHASE : XaPhase::PREPARE;
        } elseif (in_array($type, [EventType::ROTATE, EventType::FORMAT_DESCRIPTION, EventType::STOP, EventType::PREVIOUS_GTIDS], true)) {
            $this->finish();
        }
        return null;
    }

    private function requireActive(string $name): void
    {
        if ($this->phase !== TransactionPhase::ACTIVE && $this->phase !== TransactionPhase::XA_ACTIVE) {
            throw new BinlogException("{$name} 缺少活动事务");
        }
    }

    private function query(QueryKind|XaCommand|null $control): TransactionStatus|XaPhase|null
    {
        if ($control instanceof XaCommand) {
            return $this->xa($control);
        }
        if ($control === QueryKind::SAVEPOINT) {
            $this->requireActive('保存点操作');
            return null;
        }
        if ($this->inXa()) {
            throw new BinlogException('XA 分支中出现非 XA 控制语句');
        }
        if ($control === QueryKind::BEGIN) {
            if ($this->phase === TransactionPhase::ACTIVE) {
                throw new BinlogException('事务重复 BEGIN');
            }
            $this->phase = TransactionPhase::ACTIVE;
            return null;
        }
        if ($control === QueryKind::COMMIT || $control === QueryKind::ROLLBACK) {
            if ($this->phase !== TransactionPhase::ACTIVE) {
                throw new BinlogException("{$control->name} 缺少 BEGIN");
            }
            return $control === QueryKind::COMMIT ? TransactionStatus::COMMITTED : TransactionStatus::ROLLED_BACK;
        }
        // CREATE TABLE ... SELECT 等组内语句仍需等待终态。
        return $this->phase === TransactionPhase::ACTIVE ? null : TransactionStatus::COMMITTED;
    }

    private function xa(XaCommand $command): ?XaPhase
    {
        if ($command->action === 'END') {
            if ($this->phase !== TransactionPhase::XA_ACTIVE || $command->xaId !== $this->xaId) {
                throw new BinlogException('XA END 与当前分支不匹配');
            }
            $this->phase = TransactionPhase::XA_ENDED;
            return null;
        }
        if ($this->phase === TransactionPhase::XA_ENDED && $command->action === 'ROLLBACK'
            && $command->xaId === $this->xaId) {
            return XaPhase::DIRECT_ROLLBACK;
        }
        if ($this->phase !== TransactionPhase::IDLE && $this->phase !== TransactionPhase::GROUP) {
            throw new BinlogException('当前事务尚未结束，无法开始另一段 XA');
        }
        if ($command->action === 'START') {
            $this->xaId = $command->xaId;
            $this->phase = TransactionPhase::XA_ACTIVE;
            return null;
        }
        return $command->action === 'COMMIT' ? XaPhase::COMMIT : XaPhase::ROLLBACK;
    }
}
