<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;

/** @internal 日志清单固定查找上限。文件头只可排除候选，实际组决定两个边界。 */
final class GtidLocator
{
    public function __construct(private readonly BinlogScanner $scanner, private readonly array $logs)
    {
    }

    public function locate(GtidIdentifier $gtid, ?Checkpoint $from = null): GtidBoundary
    {
        $files = array_column($this->logs, 'Log_name');
        $first = $from ? array_search($from->file, $files, true) : 0;
        if ($first === false || !$files) {
            throw new CheckpointException(CheckpointError::BINLOG_PURGED, '源库已缺失起始日志');
        }
        $probe = new GtidProbe($gtid, $from);
        $last = count($files) - 1;
        for ($i = $last; $i >= $first; --$i) {
            $file = $files[$i];
            $limit = (int) $this->logs[$i]['File_size'];
            $history = new BinlogHistory();
            $minimum = $from && $file === $from->file ? $from->position : 4;
            $events = $this->scanner->file($file, $limit, $history);
            $boundary = self::find($probe->read($events, $history), $history, $gtid, $limit, $minimum);
            unset($events);
            if ($boundary !== null) {
                return $boundary;
            }
            if ($probe->earlier() === false) {
                break;
            }
            // 最近文件无须另开连接探头。仅在其明确包含目标历史时才二分更早文件。
            if ($i === $last && $probe->earlier() === true) {
                $candidate = self::candidate($first, $last, function (int $index) use ($probe): ?bool {
                    $log = $this->logs[$index];
                    $history = new BinlogHistory();
                    $stream = $this->scanner->file($log['Log_name'], (int) $log['File_size'], $history);
                    return $probe->header($stream, $history);
                });
                if ($candidate !== null) {
                    // 下一轮扫描实际文件体。若全部为 true，则目标早于允许范围。
                    $i = $candidate + 1;
                }
            }
        }
        // 未命中仍须核对 C。已扫过的前缀无需另开复制连接。
        if ($from !== null && !$probe->verified()) {
            $this->scanner->verify($from);
        }
        throw new CheckpointException(CheckpointError::INVALID_POSITION, "可读取范围内未找到 GTID {$gtid}");
    }

    /**
     * last 的文件头已确认包含目标。寻找第一个 true 的前一文件。
     * 返回 first-1 表示目标早于可读范围，null 表示需要顺序检查。
     * @param callable(int):?bool $contains
     */
    public static function candidate(int $first, int $last, callable $contains): ?int
    {
        while ($first < $last) {
            $mid = $first + intdiv($last - $first, 2);
            $earlier = $contains($mid);
            if ($earlier === null) {
                return null;
            }
            if ($earlier) {
                $last = $mid;
            } else {
                $first = $mid + 1;
            }
        }
        return $first - 1;
    }

    /** @param iterable<Event> $events 已由 BinlogHistory 校验的单个文件 */
    public static function find(
        iterable $events, BinlogHistory $history, GtidIdentifier $gtid, int $limit, int $minimum = 4,
    ): ?GtidBoundary {
        $end = null;
        $previous = $history->digest ?? null;
        foreach ($events as $event) {
            $type = $event->type;
            if ($type->isHeartbeat()) {
                continue;
            }
            if ($end === null) {
                if (($type !== EventType::GTID && $type !== EventType::GTID_TAGGED) || !$gtid->matches($event->data)) {
                    $previous = $history->digest;
                    continue;
                }
                $start = $event->startPosition();
                if ($start < $minimum) {
                    return null;
                }
                $length = $event->data->transactionLength();
                if ($length === null || $length <= strlen($event->raw) || $length > $limit - $start) {
                    throw new CheckpointException(CheckpointError::INVALID_POSITION, "无法验证 {$history->file}:{$start} 的 GTID 日志组长度");
                }
                $end = $start + $length;
                continue;
            }

            // 命中后不能切换文件或开始下一组，也不能把表映射或行数据当作事务末尾。
            if (in_array($type, [
                EventType::ROTATE, EventType::STOP, EventType::FORMAT_DESCRIPTION, EventType::PREVIOUS_GTIDS,
                EventType::GTID, EventType::GTID_TAGGED, EventType::ANONYMOUS_GTID,
            ], true) || $event->nextPosition > $end) {
                throw BinlogHistory::mismatch($history->file, $end);
            }
            $terminal = $type === EventType::XID || $type === EventType::XA_PREPARE;
            if ($terminal && $event->nextPosition < $end) {
                throw BinlogHistory::mismatch($history->file, $end);
            }
            if ($event->nextPosition === $end) {
                if (!$terminal && $type !== EventType::QUERY) {
                    throw BinlogHistory::mismatch($history->file, $end);
                }
                return new GtidBoundary($history->file, $start, $previous, $end, $history->digest);
            }
        }
        if ($end !== null) {
            throw BinlogHistory::mismatch($history->file, $end);
        }
        return null;
    }
}
