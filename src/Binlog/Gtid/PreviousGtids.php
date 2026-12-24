<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Gtid;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Data\Gtid;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\Mysqli\Exception\ProtocolException;

/** @internal PREVIOUS_GTIDS 与 COM_BINLOG_DUMP_GTID 共用集合编码。 */
final class PreviousGtids
{
    /** 只有查找时允许放弃文件头提示。 */
    public static function contains(Event $event, GtidIdentifier $gtid): ?bool
    {
        try {
            return self::read($event)->contains($gtid);
        } catch (BinlogException) {
            return null;
        }
    }

    public static function read(Event $event): GtidSet
    {
        if ($event->type !== EventType::PREVIOUS_GTIDS) {
            throw new BinlogException('目标文件缺少 PREVIOUS_GTIDS');
        }
        $length = $event->checksum === Checksum::CRC32 ? -4 : null;
        return self::decode(substr($event->raw, Event::HEADER_LENGTH, $length));
    }

    public static function decode(string $bytes): GtidSet
    {
        $reader = new Reader($bytes);
        $set = new GtidSet();
        try {
            $header = $reader->take(8);
            $format = ord($header[7]);
            if ($format > 1 || ($format === 1 && ord($header[0]) !== 1)) {
                throw new BinlogException('未知 GTID 集合格式');
            }
            $count = $format === 1 ? (new Reader($header, 1))->uint48() : unpack('P', $header)[1];
            if ($count > intdiv($reader->remaining(), 24)) {
                throw new BinlogException('GTID 来源数量与集合长度不符');
            }
            $seen = [];
            for ($i = 0; $i < $count; ++$i) {
                $key = Gtid::sid($reader->take(16));
                if ($format === 1) {
                    $size = $reader->uint8();
                    if ($size & 1 || $size > 64) {
                        throw new BinlogException('GTID 标签长度无效');
                    }
                    if ($size !== 0) {
                        $tag = strtolower($reader->take($size >> 1));
                        if (!preg_match('/^[a-z_][a-z_0-9]{0,31}$/D', $tag)) {
                            throw new BinlogException('GTID 标签无效');
                        }
                        $key .= ':' . $tag;
                    }
                }
                $intervals = $reader->uint64();
                if (isset($seen[$key]) || !is_int($intervals) || !$intervals || $intervals > intdiv($reader->remaining(), 16)) {
                    throw new BinlogException('GTID 来源重复或区间数量无效');
                }
                $seen[$key] = true;
                $last = 1;
                for ($j = 0; $j < $intervals; ++$j) {
                    $start = $reader->uint64();
                    $end = $reader->uint64();
                    if (!is_int($start) || !is_int($end) || $start < $last || $end <= $start) {
                        throw new BinlogException('GTID 区间无效');
                    }
                    $set->insert($key, $start, $end);
                    $last = $end;
                }
            }
            if ($reader->remaining()) {
                throw new BinlogException('GTID 集合尾部有多余字节');
            }
        } catch (ProtocolException $e) {
            throw new BinlogException('GTID 集合截断', 0, $e);
        }
        return $set;
    }

    public static function encode(GtidSet $set): string
    {
        $tagged = $set->hasTags();
        $ranges = $set->ranges();
        $count = count($ranges);
        $data = $tagged ? "\1" . substr(pack('P', $count), 0, 6) . "\1" : pack('P', $count);
        foreach ($ranges as $key => $intervals) {
            $data .= hex2bin(str_replace('-', '', substr($key, 0, 36)));
            if ($tagged) {
                $tag = substr($key, 37);
                $data .= chr(strlen($tag) << 1) . $tag;
            }
            $data .= pack('P', count($intervals));
            foreach ($intervals as [$start, $end]) {
                $data .= pack('PP', $start, $end);
            }
        }
        return $data;
    }
}
