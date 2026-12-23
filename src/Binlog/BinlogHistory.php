<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\Rotate;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use Generator;

/** @internal 按文件验证日志连续性。起始控制包不推进断点。 */
final class BinlogHistory
{
    public string $file;

    private int $read;
    private bool $stopped;
    private ?Rotate $target;
    private bool $initial;
    private bool $awaitingSet;
    private array $successors = [];

    /** 崩溃恢复时可能没有 STOP。只接受启动时已关闭的文件及其紧邻的后继文件。 */
    public function rememberFiles(array $logs): void
    {
        $this->successors = [];
        for ($i = 1; $i < count($logs); ++$i) {
            $old = $logs[$i - 1];
            $this->successors[$old['Log_name']] = [(int) $old['File_size'], $logs[$i]['Log_name']];
        }
    }

    /** 起始自动定位允许省略已覆盖的前缀，此时只知道最后可见事件的下界。 */
    public function verifyRotation(
        Event $event, string $file, int $read, ?string $expected, bool $stopped = false, bool $prefix = false,
    ): bool {
        $target = $event->data->file;
        $real = $event->nextPosition !== 0 && !($event->flags & 0x20);
        if ($target === '' || $target === $file || $event->data->position !== 4
            || ($expected !== null && $expected !== $target)) {
            throw self::mismatch($target, 4);
        }
        if ($prefix && $event->nextPosition !== 0 && $event->startPosition() < $read) {
            throw self::mismatch($file, $read);
        }
        if ($real) {
            if ($expected !== null || $stopped) {
                throw self::mismatch($file, $read);
            }
            if (!$prefix) {
                self::checkPosition($event, $file, $read);
            }
        } elseif (!$stopped && $expected === null) {
            [$size, $next] = $this->successors[$file] ?? [null, null];
            if ($target !== $next || ($prefix ? $size < $read : $size !== $read)) {
                throw self::mismatch($target, 4);
            }
        }
        return $real;
    }

    private static function checkPosition(Event $event, string $file, int $position): void
    {
        $start = $event->startPosition();
        if ($position !== $start) {
            throw new CheckpointException(CheckpointError::HISTORY_MISMATCH,
                "日志位置不连续，{$file} 预期 {$position}，{$event->type->name} 实际从 {$start} 开始");
        }
    }

    public static function mismatch(string $file, int $position): CheckpointException
    {
        return new CheckpointException(CheckpointError::HISTORY_MISMATCH,
            "无法验证 {$file}:{$position} 的日志历史，已停止恢复");
    }

    /** 轮转后等待目标文件头完整，再交出可确认的边界。 */
    public function track(Checkpoint $checkpoint, iterable $events): Generator
    {
        return $this->trackFrom($checkpoint->file, $checkpoint->position, $events);
    }

    public function trackFrom(string $file, int $read, iterable $events): Generator
    {
        $this->start($file, $read);
        foreach ($events as $event) {
            $this->accept($event);
            yield $event;
            unset($event);
        }
    }

    /** @return Generator<BinlogPosition|null,Event> 键只在本条事件确认新文件头时有值。 */
    public function verified(Checkpoint $from, iterable $events): Generator
    {
        $this->start($from->file, $from->position);
        foreach ($events as $event) {
            yield $this->accept($event) => $event;
            unset($event);
        }
    }

    public function start(string $file, int $position): void
    {
        $this->file = $file;
        $this->read = $position;
        $this->stopped = $this->awaitingSet = false;
        $this->target = null;
        $this->initial = true;
    }

    /** 只在本条事件确认新文件头时返回位置。轮转事件本身仍属于旧文件。 */
    public function accept(Event $event): ?BinlogPosition
    {
        $boundary = null;
        $afterFormat = $this->awaitingSet;
        if ($this->awaitingSet && !$event->type->isHeartbeat()) {
            $this->awaitingSet = false;
            if ($event->type !== EventType::PREVIOUS_GTIDS) {
                // 文件没有集合。冻结格式描述末尾，不能把第一笔事务一起确认。
                $boundary = new BinlogPosition($this->file, $this->read);
            }
        }
        if ($event->type === EventType::ROTATE) {
            $next = $event->data->file;
            if ($next !== $this->file) {
                $this->verifyRotation($event, $this->file, $this->read, $this->target?->file, $this->stopped);
                $this->target = $event->data;
            } elseif ($this->target !== null || !$this->initial || $event->nextPosition !== 0 || $event->data->position !== $this->read) {
                throw self::mismatch($this->file, $this->read);
            }
        } elseif ($event->type === EventType::FORMAT_DESCRIPTION) {
            if ($this->target !== null) {
                self::checkPosition($event, $this->target->file, $this->target->position);
                $this->file = $this->target->file;
                $this->awaitingSet = true;
                $this->target = null;
                $this->stopped = false;
                $this->read = $event->nextPosition;
            } elseif ($this->initial) {
                // 位置 4 读取实际文件头，其他起点补发的格式描述仅用于解码。
                if ($this->read === 4) {
                    self::checkPosition($event, $this->file, 4);
                    $this->read = $event->nextPosition;
                } elseif ($event->nextPosition > $this->read) {
                    throw self::mismatch($this->file, $this->read);
                }
            } else {
                throw self::mismatch($this->file, $this->read);
            }
            $this->initial = false;
        } elseif (!$event->type->isHeartbeat()) {
            if ($this->target !== null || $this->stopped) {
                throw self::mismatch($this->target?->file ?? $this->file, $event->nextPosition);
            }
            self::checkPosition($event, $this->file, $this->read);
            $this->initial = false;
            $this->read = $event->nextPosition;
            $this->stopped = $event->type === EventType::STOP;
            if ($afterFormat && $event->type === EventType::PREVIOUS_GTIDS) {
                $boundary = new BinlogPosition($this->file, $this->read);
            }
        }
        return $boundary;
    }
}
