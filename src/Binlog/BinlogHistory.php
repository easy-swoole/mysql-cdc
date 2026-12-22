<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\FormatDescription;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use Generator;

/** @internal 按文件验证日志连续性。摘要只覆盖物理事件，不包含复制连接产生的控制包。 */
final class BinlogHistory
{
    public string $file;
    public ?string $digest;

    /** 只在确认文件头结束的事件上提供这一对边界，不含后续业务字节。 */
    public ?int $headerEnd = null;
    public ?string $headerDigest = null;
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

    public static function extend(?string $previous, Event $event): string
    {
        $raw = $event->raw;
        if ($event->type === EventType::FORMAT_DESCRIPTION) {
            $raw = FormatDescription::normalizeFlags($raw);
        }
        $context = hash_init('sha256');
        hash_update($context, $previous ?? '');
        hash_update($context, $raw);
        return hash_final($context);
    }

    /**
     * 从文件头扫描至 P0。有并发写入时额外检查到 P1，但保存的摘要仍止于 P0。
     * 返回时生成器停在最后一条已检查的事件，不预取下一笔事务。
     * @return array{string,Event,Event}
     */
    public static function prefix(Generator $events, string $file, int $start, int $end, float $timeout): array
    {
        $rotate = $events->current();
        if ($rotate?->type !== EventType::ROTATE || $rotate->data->file !== $file || $rotate->data->position !== 4) {
            throw self::mismatch($file, $start);
        }
        $digest = $format = null;
        $position = 4;
        $lastProgress = hrtime(true);
        do {
            $events->next();
            $event = $events->current();
            if ($event?->type->isHeartbeat()) {
                // 只限制历史扫描无进展的时间，不限制整个文件的扫描耗时或实时订阅空闲时间。
                if (hrtime(true) - $lastProgress >= $timeout * 1_000_000_000) {
                    throw new \RuntimeException("校验 {$file}:{$end} 超时，物理事件停在 {$position}");
                }
                continue;
            }
            if ($event === null) {
                // 有限扫描提前结束不证明网络断开，不能把缺失历史当成重连信号。
                throw new CheckpointException(CheckpointError::HISTORY_MISMATCH,
                    "校验 {$file}:{$end} 前复制流提前结束，最后物理位置 {$position}");
            }
            if ($event->type === EventType::ROTATE) {
                throw self::mismatch($file, $end);
            }
            self::checkPosition($event, $file, $position);
            if ($format === null) {
                if ($event->type !== EventType::FORMAT_DESCRIPTION) {
                    throw self::mismatch($file, $start);
                }
                $format = $event;
            }
            // 从位置 4 开始时，摘要锚定该文件的格式描述。
            if ($position < $start || $position === 4) {
                $digest = self::extend($digest, $event);
                if ($start !== 4 && $event->nextPosition > $start) {
                    throw self::mismatch($file, $start);
                }
            } else {
                self::checkConcurrentWrite($event);
            }
            $position = $event->nextPosition;
            $lastProgress = hrtime(true);
        } while ($format === null || $position < $end);
        if ($end !== 4 && $position !== $end) {
            throw self::mismatch($file, $end);
        }
        return [$digest, $rotate, $format];
    }

    /** 采集窗口仅放行可确定不改变表结构的 ROW 事务。 */
    public static function checkConcurrentWrite(Event $event): void
    {
        $safe = match ($event->type) {
            EventType::GTID, EventType::GTID_TAGGED, EventType::ANONYMOUS_GTID,
            EventType::TABLE_MAP, EventType::ROWS_QUERY, EventType::WRITE_ROWS,
            EventType::UPDATE_ROWS, EventType::DELETE_ROWS, EventType::XID => true,
            EventType::QUERY => $event->data->errorCode === 0
                && QueryClassifier::transactionControl($event->data->sql) !== null,
            default => false,
        };
        if (!$safe) {
            throw new BootstrapException('采集期间存在 DDL、XA 或无法确认的事件，请重新初始化');
        }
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
        return $this->trackFrom($checkpoint->file, $checkpoint->position, $checkpoint->historyDigest, $events);
    }

    /** 物理历史无需依赖业务表结构，定位扫描直接从已验证的文件头开始。 */
    public function trackFrom(string $file, int $read, ?string $digest, iterable $events): Generator
    {
        $this->file = $file;
        $this->digest = $digest;
        $stopped = false;
        $target = null;
        $initial = true;
        $awaitingSet = false;
        foreach ($events as $event) {
            $this->headerEnd = $this->headerDigest = null;
            $afterFormat = $awaitingSet;
            if ($awaitingSet && !$event->type->isHeartbeat()) {
                $awaitingSet = false;
                if ($event->type !== EventType::PREVIOUS_GTIDS) {
                    // 文件没有集合。冻结格式描述末尾，不能把第一笔事务一起确认。
                    $this->headerEnd = $read;
                    $this->headerDigest = $this->digest;
                }
            }
            if ($event->type === EventType::ROTATE) {
                $next = $event->data->file;
                $real = $event->nextPosition !== 0 && !($event->flags & 0x20);
                if ($real) {
                    self::checkPosition($event, $this->file, $read);
                    if ($target !== null || $stopped) {
                        throw self::mismatch($this->file, $read);
                    }
                }
                if ($target !== null && $next !== $target->file) {
                    throw self::mismatch($next, 4);
                }
                if ($next !== $this->file) {
                    $adjacent = ($this->successors[$this->file] ?? null) === [$read, $next];
                    if ((!$real && !$stopped && !$adjacent && $target === null) || $event->data->position !== 4) {
                        throw self::mismatch($next, 4);
                    }
                    $target = $event->data;
                } elseif ($real || !$initial) {
                    throw self::mismatch($next, 4);
                }
            } elseif ($event->type === EventType::FORMAT_DESCRIPTION) {
                if ($target !== null) {
                    self::checkPosition($event, $target->file, $target->position);
                    $this->file = $target->file;
                    $awaitingSet = true;
                    $this->digest = self::extend(null, $event);
                    $target = null;
                    $stopped = false;
                    $read = $event->nextPosition;
                } elseif ($initial) {
                    // 前缀校验已读过起始格式描述。位置 4 的断点锚定在该事件上。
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
                $this->digest = self::extend($this->digest, $event);
                if ($afterFormat && $event->type === EventType::PREVIOUS_GTIDS) {
                    $this->headerEnd = $read;
                    $this->headerDigest = $this->digest;
                }
            }
            yield $event;
        }
    }
}
