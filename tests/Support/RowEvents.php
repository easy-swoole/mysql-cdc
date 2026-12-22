<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;

/** 构造 TABLE_MAP 和 ROWS，保留协议头、列数和位图边界。 */
trait RowEvents
{
    private static function length(int $value): string
    {
        return $value < 251 ? chr($value) : "\xfc" . pack('v', $value);
    }

    private static function event(EventType $type, string $body): Event
    {
        $raw = pack('VCVVVv', 123, $type->value, 12, 19 + strlen($body), 456, 1) . $body;
        return (new EventDecoder(Checksum::NONE))->decode($raw);
    }

    private static function map(string $types, string $metadata = '', string $optional = ''): Event
    {
        return self::event(EventType::TABLE_MAP, pack('Vvv', 1, 0, 1) . "\x01d\0\x01t\0"
            . self::length(strlen($types)) . $types . self::length(strlen($metadata)) . $metadata
            . str_repeat("\xff", intdiv(strlen($types) + 7, 8)) . $optional);
    }

    private static function rows(string $bytes, int $columns = 1, int $id = 1, EventType $type = EventType::WRITE_ROWS): Event
    {
        return self::event($type, pack('Vvvv', $id, 0, 1, 2) . self::length($columns) . $bytes);
    }
}
