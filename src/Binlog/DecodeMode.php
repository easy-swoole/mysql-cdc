<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

/** @internal 仅控制事件体解析，所有模式都检查长度和校验码。 */
enum DecodeMode
{
    case HEADER;
    case GTID;
    case SCHEMA;
    case FULL;

    public function reads(EventType $type): bool
    {
        return match ($type) {
            EventType::ROTATE, EventType::FORMAT_DESCRIPTION => true,
            EventType::GTID, EventType::ANONYMOUS_GTID, EventType::GTID_TAGGED =>
                $this === self::GTID || $this === self::FULL,
            EventType::QUERY => $this === self::SCHEMA || $this === self::FULL,
            default => $this === self::FULL,
        };
    }
}
