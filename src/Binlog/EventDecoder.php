<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\AbstractInterface\EventDataInterface;
use EasySwoole\MysqlCdc\Binlog\Data\FormatDescription;
use EasySwoole\MysqlCdc\Binlog\Data\Gtid;
use EasySwoole\MysqlCdc\Binlog\Data\Heartbeat;
use EasySwoole\MysqlCdc\Binlog\Data\Query;
use EasySwoole\MysqlCdc\Binlog\Data\Rotate;
use EasySwoole\MysqlCdc\Binlog\Data\Rows;
use EasySwoole\MysqlCdc\Binlog\Data\RowsQuery;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Binlog\Data\XaPrepare;
use EasySwoole\MysqlCdc\Binlog\Data\Xid;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\Mysqli\Exception\ProtocolException;

/** 每条复制流独占一个解码器。首次 ROTATE 使用会话协商值，之后跟随每个文件的格式描述。 */
final class EventDecoder
{
    public function __construct(private Checksum $checksum)
    {
    }

    /** 输入完整事件，不含复制包开头的 OK 字节。 */
    public function decode(string $raw, DecodeMode $mode = DecodeMode::FULL): Event
    {
        $size = strlen($raw);
        if ($size < Event::HEADER_LENGTH) {
            throw new BinlogException('Binlog 事件头不完整');
        }
        $header = unpack('Vtimestamp/Ctype/VserverId/Vsize/VnextPosition/vflags', $raw);
        if ($header['size'] !== $size) {
            throw new BinlogException('Binlog 事件长度不匹配');
        }
        $type = EventType::tryFrom($header['type']) ?? EventType::UNKNOWN;
        $format = $type === EventType::FORMAT_DESCRIPTION;
        $checksum = $this->checksum;
        if ($format) {
            // MySQL 8 的格式描述固定保留算法字节与四字节尾部，即使后续事件关闭校验。
            if ($size < Event::HEADER_LENGTH + 57 + 5) {
                throw new BinlogException('Binlog 格式描述不完整');
            }
            $checksum = Checksum::tryFrom(ord($raw[-5])) ?? throw new BinlogException('不支持的 Binlog 校验算法');
        }
        if ($checksum === Checksum::CRC32) {
            if ($size < Event::HEADER_LENGTH + 4) {
                throw new BinlogException('Binlog 事件缺少 CRC32');
            }
            $covered = substr($raw, 0, -4);
            if ($format) {
                $covered = FormatDescription::normalizeFlags($covered);
            }
            if (pack('V', crc32($covered)) !== substr($raw, -4)) {
                throw new BinlogException("Binlog CRC32 校验失败，类型 {$header['type']}，下一位置 {$header['nextPosition']}");
            }
            unset($covered);
        }
        $trailer = $format ? 5 : ($checksum === Checksum::CRC32 ? 4 : 0);
        // 固定长度属于事件格式，即使跳过事件体也能核对。
        if ($type === EventType::XID && $size - Event::HEADER_LENGTH - $trailer !== 8) {
            throw new BinlogException('XID 事件长度无效');
        }
        $data = null;
        try {
            if ($type !== EventType::TRANSACTION_PAYLOAD && $mode->reads($type)) {
                $body = new Reader(substr($raw, Event::HEADER_LENGTH, $size - Event::HEADER_LENGTH - $trailer));
                $data = $this->decodeBody($type, $body);
            }
        } catch (ProtocolException $error) {
            throw new BinlogException("{$type->name} 事件体截断或长度编码无效", 0, $error);
        }
        // 格式描述通过全部校验后才允许切换算法。
        $this->checksum = $checksum;
        return new Event($raw, $header['timestamp'], $type, $header['type'], $header['serverId'],
            $header['nextPosition'], $header['flags'], $checksum, $data);
    }

    private function decodeBody(EventType $type, Reader $body): ?EventDataInterface
    {
        if ($type->isRows()) {
            return Rows::decode($body, $type->isUpdateRows());
        }
        return match ($type) {
            EventType::FORMAT_DESCRIPTION => FormatDescription::decode($body),
            EventType::ROTATE => new Rotate($body->uint64(), $this->nonEmpty($body, $type)),
            EventType::HEARTBEAT => new Heartbeat($this->nonEmpty($body, $type)),
            EventType::STOP => $body->remaining() ? throw new BinlogException('STOP 事件体应为空') : null,
            EventType::XID => new Xid($body->uint64()),
            EventType::GTID_TAGGED => Gtid::tagged($body),
            EventType::XA_PREPARE => XaPrepare::decode($body),
            EventType::GTID, EventType::ANONYMOUS_GTID => Gtid::decode($body, $type === EventType::ANONYMOUS_GTID),
            EventType::QUERY => Query::decode($body),
            EventType::ROWS_QUERY => $this->rowsQuery($body),
            EventType::TABLE_MAP => TableMap::decode($body),
            // 未解码的事件照常交给原始流调用方，不推断其事务语义。
            default => null,
        };
    }

    private function rowsQuery(Reader $body): RowsQuery
    {
        // 首字节是历史保留字段，不可据此截断长 SQL。
        $body->uint8();
        return new RowsQuery($this->nonEmpty($body, EventType::ROWS_QUERY));
    }

    private function nonEmpty(Reader $body, EventType $type): string
    {
        return $body->remaining() ? $body->rest() : throw new BinlogException("{$type->name} 事件缺少内容");
    }
}
