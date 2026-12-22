<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\Mysqli\Exception\ProtocolException;

/** @internal 只提供定位提示。无法识别集合时改用顺序扫描。 */
final class PreviousGtids
{
    public static function contains(Event $event, GtidIdentifier $gtid): ?bool
    {
        if ($event->type !== EventType::PREVIOUS_GTIDS) {
            return null;
        }
        $trailer = $event->checksum === Checksum::CRC32 ? 4 : 0;
        $reader = new Reader(substr($event->raw, Event::HEADER_LENGTH, $trailer ? -$trailer : null));
        $uuid = str_replace('-', '', $gtid->uuid);
        $number = $gtid->sequence;
        $tag = $gtid->tag ?? '';
        try {
            $header = $reader->take(8);
            $format = ord($header[7]);
            if ($format > 1 || ($format === 1 && ord($header[0]) !== 1)) {
                return null;
            }
            $count = $format === 1 ? (new Reader($header, 1))->uint48() : unpack('P', $header)[1];
            $found = false;
            $seen = [];
            for ($i = 0; $i < $count; ++$i) {
                $sid = bin2hex($reader->take(16));
                $label = '';
                if ($format === 1) {
                    $size = $reader->uint8();
                    if ($size & 1 || $size > 64) {
                        return null;
                    }
                    $label = strtolower($reader->take($size >> 1));
                    if ($label !== '' && !preg_match('/^[a-z_][a-z_0-9]{0,31}$/D', $label)) {
                        return null;
                    }
                }
                $key = $sid . ':' . $label;
                if (isset($seen[$key])) {
                    return null;
                }
                $seen[$key] = true;
                $matches = $sid === $uuid && $tag === $label;
                $intervals = $reader->uint64();
                if (!is_int($intervals) || $intervals > intdiv($reader->remaining(), 16)) {
                    return null;
                }
                $last = 1;
                for ($j = 0; $j < $intervals; ++$j) {
                    $start = $reader->uint64();
                    $end = $reader->uint64();
                    if (!is_int($start) || !is_int($end) || $start < $last || $end <= $start) {
                        return null;
                    }
                    $last = $end;
                    if ($matches && $start <= $number && $number < $end) {
                        $found = true;
                    }
                }
            }
            return $reader->remaining() ? null : $found;
        } catch (ProtocolException) {
            return null;
        }
    }
}
