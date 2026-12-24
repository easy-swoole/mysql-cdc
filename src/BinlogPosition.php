<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Exception\CheckpointException;

/** 同一源的一处日志边界。 */
final class BinlogPosition
{
    public const MIN_POSITION = 4;
    public const MAX_POSITION = 0xffffffff;

    /** @internal 文件复制命令与物理事件头共用无符号 32 位偏移。 */
    public static function isValidOffset(int $position): bool
    {
        return $position >= self::MIN_POSITION && $position <= self::MAX_POSITION;
    }

    /** @internal 拒绝无法表示的源端位置或显式跳转目标。 */
    public static function checkOffset(string $file, int $position): void
    {
        if (!self::isValidOffset($position)) {
            throw new CheckpointException(CheckpointError::INVALID_POSITION, "{$file}:{$position} 超出 binlog 文件位置范围");
        }
    }

    /** @internal SQLite 比较旧位置时两种模式都需要 UUID。 */
    public static function from(Checkpoint $checkpoint): self
    {
        return new self($checkpoint->file, $checkpoint->position, $checkpoint->serverUuid);
    }

    public function __construct(public readonly string $file, public readonly int $position, public readonly ?string $serverUuid = null)
    {
    }
}
