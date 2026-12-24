<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;

/** @internal 只核对物理跨度。终态由消费方判定，纯定位不解析 QUERY。 */
final class GroupLength
{
    /** 定位时必须在给定上限内找到完整组。实时消费允许组头没有长度。 */
    public static function declaredEnd(Event $head, string $file, ?int $limit = null): ?int
    {
        $start = $head->startPosition();
        $length = $head->data->transactionLength();
        if ($limit !== null && ($length === null || $length <= strlen($head->raw) || $length > $limit - $start)) {
            throw new CheckpointException(CheckpointError::INVALID_POSITION, "无法验证 {$file}:{$start} 的日志组长度");
        }
        if ($length === null) {
            return null;
        }
        if ($length > BinlogPosition::MAX_POSITION - $start) {
            throw new CheckpointException(CheckpointError::HISTORY_MISMATCH, "{$file}:{$start} 事务物理长度超出位置范围");
        }
        return $start + $length;
    }

    /** 纯定位遇到 QUERY 时终态未知，允许它出现在组内或恰好结束该组。 */
    public static function check(Event $event, string $file, int $expected, ?bool $closed, ?QueryKind $control = null): void
    {
        $actual = $event->nextPosition;
        if ($actual > $expected || ($closed === true && $actual < $expected)
            || ($closed === false && $actual === $expected)) {
            $name = $control?->name ?? $event->type->name;
            throw new CheckpointException(CheckpointError::HISTORY_MISMATCH,
                "{$file}:{$actual} {$name} 事务边界与组头声明的物理长度不匹配，预期组尾 {$expected}");
        }
    }
}
