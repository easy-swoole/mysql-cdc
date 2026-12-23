<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\AbstractInterface\EventDataInterface;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;

final class FormatDescription implements EventDataInterface
{
    /** @param array<int,int> $postHeaderLengths 按事件类型编号索引。 */
    private function __construct(
        public readonly int $binlogVersion,
        public readonly string $serverVersion,
        public readonly int $createdAt,
        public readonly int $headerLength,
        public readonly array $postHeaderLengths,
    ) {
    }

    /** 源库开关文件会修改 LOG_EVENT_BINLOG_IN_USE_F。CRC 按清零后的头部计算。 */
    public static function normalizeFlags(string $raw): string
    {
        $raw[17] = chr(ord($raw[17]) & 0xfe);
        return $raw;
    }

    public static function decode(Reader $body): self
    {
        $version = $body->uint16();
        $server = rtrim($body->take(50), "\0");
        $created = $body->uint32();
        $header = $body->uint8();
        if ($version !== 4 || $header !== Event::HEADER_LENGTH) {
            throw new BinlogException('不支持的 Binlog 格式或公共头长度');
        }
        $lengths = unpack('C*', $body->rest());
        // 只按以下布局解析，遇到不同的头长度须停止，避免后续字段错位。
        $expected = [
            EventType::QUERY->value => 13,
            EventType::ROTATE->value => 8,
            EventType::TABLE_MAP->value => 8,
            EventType::WRITE_ROWS->value => 10,
            EventType::UPDATE_ROWS->value => 10,
            EventType::DELETE_ROWS->value => 10,
        ];
        foreach ($expected as $type => $size) {
            if (($lengths[$type] ?? null) !== $size) {
                throw new BinlogException("不支持的 Binlog 事件头长度，类型 {$type}");
            }
        }
        return new self($version, $server, $created, $header, $lengths);
    }
}
