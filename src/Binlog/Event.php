<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

/** 单个 v4 事件。raw 保留线上的完整事件，data 为已支持的事件体。 */
final class Event
{
    public const HEADER_LENGTH = 19;

    public function __construct(
        public readonly string $raw,
        public readonly int $timestamp,
        public readonly EventType $type,
        public readonly int $typeCode,
        public readonly int $serverId,
        public readonly int $nextPosition,
        public readonly int $flags,
        public readonly Checksum $checksum,
        public readonly ?EventData $data,
    ) {
    }
}
