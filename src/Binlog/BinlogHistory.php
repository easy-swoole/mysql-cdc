<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use Generator;

/** @internal 按文件验证日志连续性。起始控制包不推进断点。 */
final class BinlogHistory
{
    public string $file;

    /** 只在确认文件头结束的事件上提供该边界，不含后续业务字节。 */
    public ?int $headerEnd = null;
    private array $successors = [];
    private array $files = [];

    public function files(): array
    {
        return $this->files;
    }

    /** 崩溃恢复时可能没有 STOP。只接受启动时已关闭的文件及其紧邻的后继文件。 */
    public function rememberFiles(array $logs): void
    {
        $this->files = $logs;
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

    /** @return Generator<string,Event> 跳转按事件所属文件判断边界，轮转本身仍属于旧文件。 */
    public function byFile(Checkpoint $from, iterable $events): Generator
    {
        foreach ($this->track($from, $events) as $event) {
            yield $this->file => $event;
        }
    }

    /** 从请求位置检查物理事件，独立于表结构和事务交付。 */
    public function trackFrom(string $file, int $read, iterable $events): Generator
    {
        $this->file = $file;
        $stopped = false;
        $target = null;
        $initial = true;
        $awaitingSet = false;
        foreach ($events as $event) {
            $this->headerEnd = null;
            $afterFormat = $awaitingSet;
            if ($awaitingSet && !$event->type->isHeartbeat()) {
                $awaitingSet = false;
                if ($event->type !== EventType::PREVIOUS_GTIDS) {
                    // 文件没有集合。冻结格式描述末尾，不能把第一笔事务一起确认。
                    $this->headerEnd = $read;
                }
            }
            if ($event->type === EventType::ROTATE) {
                $next = $event->data->file;
                if ($next !== $this->file) {
                    $this->verifyRotation($event, $this->file, $read, $target?->file, $stopped);
                    $target = $event->data;
                } elseif ($target !== null || !$initial || $event->nextPosition !== 0 || $event->data->position !== $read) {
                    throw self::mismatch($this->file, $read);
                }
            } elseif ($event->type === EventType::FORMAT_DESCRIPTION) {
                if ($target !== null) {
                    self::checkPosition($event, $target->file, $target->position);
                    $this->file = $target->file;
                    $awaitingSet = true;
                    $target = null;
                    $stopped = false;
                    $read = $event->nextPosition;
                } elseif ($initial) {
                    // 位置 4 读取实际文件头，其他起点补发的格式描述仅用于解码。
                    if ($read === 4) {
                        self::checkPosition($event, $this->file, 4);
                        $read = $event->nextPosition;
                    } elseif ($event->nextPosition > $read) {
                        throw self::mismatch($this->file, $read);
                    }
                } else {
                    throw self::mismatch($this->file, $read);
                }
                $initial = false;
            } elseif (!$event->type->isHeartbeat()) {
                if ($target !== null || $stopped) {
                    throw self::mismatch($target?->file ?? $this->file, $event->nextPosition);
                }
                self::checkPosition($event, $this->file, $read);
                $initial = false;
                $read = $event->nextPosition;
                $stopped = $event->type === EventType::STOP;
                if ($afterFormat && $event->type === EventType::PREVIOUS_GTIDS) {
                    $this->headerEnd = $read;
                }
            }
            yield $event;
        }
    }
}
