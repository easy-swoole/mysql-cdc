<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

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

    public int $fileStart;
    private array $successors = [];

    /** 崩溃恢复时可能没有 STOP。只接受启动时已关闭的文件及其紧邻的后继文件。 */
    public function rememberFiles(array $logs): void
    {
        for ($i = 1; $i < count($logs); ++$i) {
            $old = $logs[$i - 1];
            $this->successors[$old['Log_name']] = [(int) $old['File_size'], $logs[$i]['Log_name']];
        }
    }

    private static function extend(?string $previous, Event $event): string
    {
        $raw = $event->raw;
        if ($event->type === EventType::FORMAT_DESCRIPTION) {
            // 文件关闭会清除 LOG_EVENT_BINLOG_IN_USE_F，不改变其历史内容。
            $raw[17] = chr(ord($raw[17]) & 0xfe);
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
            if ($event === null || $event->type === EventType::ROTATE
                || $event->nextPosition !== $position + strlen($event->raw)) {
                throw self::mismatch($file, $start);
            }
            if ($format === null) {
                if ($event->type !== EventType::FORMAT_DESCRIPTION) {
                    throw self::mismatch($file, $start);
                }
                $format = $event;
            }
            // 轮转断点为 4，其摘要锚定目标文件的格式描述。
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
    private static function checkConcurrentWrite(Event $event): void
    {
        $safe = match ($event->type) {
            EventType::GTID, EventType::GTID_TAGGED, EventType::ANONYMOUS_GTID,
            EventType::TABLE_MAP, EventType::ROWS_QUERY, EventType::WRITE_ROWS,
            EventType::UPDATE_ROWS, EventType::DELETE_ROWS, EventType::XID => true,
            EventType::QUERY => in_array($event->data->sql, ['BEGIN', 'COMMIT', 'ROLLBACK'], true),
            default => false,
        };
        if (!$safe) {
            throw new BootstrapException('采集期间存在 DDL、XA 或无法确认的事件，请重新初始化');
        }
    }

    public static function mismatch(string $file, int $position): CheckpointException
    {
        return new CheckpointException(CheckpointError::HISTORY_MISMATCH,
            "无法验证 {$file}:{$position} 的日志历史，已停止恢复");
    }

    /** 真实轮转或 STOP 后的模拟轮转，都等到目标文件格式描述通过解码再确认。 */
    public function track(Checkpoint $checkpoint, iterable $events): Generator
    {
        $this->file = $checkpoint->file;
        $this->digest = $checkpoint->historyDigest;
        $read = $checkpoint->position;
        $stopped = false;
        $target = null;
        foreach ($events as $event) {
            if ($event->type === EventType::ROTATE) {
                $next = $event->data->file;
                $real = $event->nextPosition !== 0 && !($event->flags & 0x20);
                if ($target !== null && $next !== $target->file) {
                    throw self::mismatch($next, 4);
                }
                if ($next !== $this->file) {
                    $adjacent = ($this->successors[$this->file] ?? null) === [$read, $next];
                    if ((!$real && !$stopped && !$adjacent && $target === null) || $event->data->position !== 4) {
                        throw self::mismatch($next, 4);
                    }
                    $target = $event->data;
                } elseif ($real) {
                    throw self::mismatch($next, 4);
                }
            } elseif ($event->type === EventType::FORMAT_DESCRIPTION) {
                if ($target !== null) {
                    if ($event->nextPosition !== $target->position + strlen($event->raw)) {
                        throw self::mismatch($target->file, $target->position);
                    }
                    $this->file = $target->file;
                    $this->fileStart = $target->position;
                    $this->digest = self::extend(null, $event);
                    $target = null;
                    $stopped = false;
                    $read = $event->nextPosition;
                } else {
                    $read = max($read, $event->nextPosition);
                }
            } elseif (!$event->type->isHeartbeat()) {
                if ($target !== null || $stopped) {
                    throw self::mismatch($target?->file ?? $this->file, $event->nextPosition);
                }
                $read = $event->nextPosition;
                $stopped = $event->type === EventType::STOP;
                $this->digest = self::extend($this->digest, $event);
            }
            yield $event;
        }
    }
}
