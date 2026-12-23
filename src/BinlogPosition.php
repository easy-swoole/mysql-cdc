<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 同一源的一处日志边界。 */
final class BinlogPosition
{
    /** @internal SQLite 比较旧位置时两种模式都需要 UUID。 */
    public static function from(Checkpoint $checkpoint): self
    {
        return new self($checkpoint->file, $checkpoint->position, $checkpoint->serverUuid);
    }

    public function __construct(public readonly string $file, public readonly int $position, public readonly ?string $serverUuid = null)
    {
    }
}
