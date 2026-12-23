<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\Mysqli\Exception\ProtocolException;
use Generator;

/** @internal 物理连续性检查之后展开事务。外层 CRC 已验证，内部事件没有独立 CRC 和确认位置。 */
final class TransactionPayload
{
    private ?Event $head = null;

    /** 只读行流和采集窗口也沿用相同的组头检查。 */
    public static function expand(iterable $events, DecodeMode $mode = DecodeMode::FULL): Generator
    {
        $payload = new self();
        foreach ($events as $event) {
            $inner = $payload->accept($event, $mode);
            if ($inner === null) {
                yield $event;
            } else {
                foreach ($inner as $item) {
                    yield $item;
                }
                unset($item);
            }
            unset($event, $inner);
        }
    }

    /** 普通事件原样处理。只有压缩载荷需要额外迭代器。 */
    public function accept(Event $event, DecodeMode $mode = DecodeMode::FULL): ?Generator
    {
        if ($event->type !== EventType::TRANSACTION_PAYLOAD) {
            if (!$event->type->isHeartbeat()) {
                $this->head = $event->type->isGroupHeader() ? $event : null;
            }
            return null;
        }
        $head = $this->head ?? throw new BinlogException('压缩事务缺少组头');
        $this->head = null;
        $length = $head->data?->transactionLength();
        if ($length !== null && $event->nextPosition - $head->startPosition() !== $length) {
            throw new BinlogException('压缩事务与组头声明的物理长度不匹配');
        }
        return self::checked($event, $mode);
    }

    private static function checked(Event $event, DecodeMode $mode): Generator
    {
        try {
            yield from self::unpack($event, $mode);
        } catch (ProtocolException | BinlogException $e) {
            throw new BinlogException("事务载荷解码失败，下一位置 {$event->nextPosition}：" . $e->getMessage(), 0, $e);
        }
    }

    private static function unpack(Event $outer, DecodeMode $mode): Generator
    {
        $input = new Reader($outer->raw, Event::HEADER_LENGTH);
        $fields = [];
        while (($type = $input->length()) !== 0) {
            $length = $input->length();
            $field = new Reader($input->take($length));
            if ($type <= 3) {
                $value = $field->length();
                if ($field->remaining() || isset($fields[$type])) {
                    throw new BinlogException('事务载荷头字段重复或长度错误');
                }
                $fields[$type] = $value;
            }
        }
        $length = $input->remaining() - ($outer->checksum === Checksum::CRC32 ? 4 : 0);
        if ($length <= 0 || ($fields[1] ?? null) !== $length) {
            throw new BinlogException('事务载荷物理长度不匹配');
        }
        $blocks = match ($fields[2] ?? null) {
            0 => ZstdFrame::blocks($input, $length),
            255 => self::plain($input, $length),
            default => throw new BinlogException('未知事务压缩算法'),
        };
        $remaining = $fields[3] ?? ($fields[2] === 255 ? $length : 0);
        $decoder = new EventDecoder(Checksum::NONE);
        $pending = '';
        $last = null;
        foreach ($blocks as $chunk) {
            $remaining -= strlen($chunk);
            if ($remaining < 0) {
                throw new BinlogException('事务载荷超出声明长度');
            }
            $pending .= $chunk;
            $offset = 0;
            while (strlen($pending) - $offset >= Event::HEADER_LENGTH) {
                $size = unpack('V', $pending, $offset + 9)[1];
                if ($size < Event::HEADER_LENGTH || $size > $remaining + strlen($pending) - $offset) {
                    throw new BinlogException('内部事件长度错误');
                }
                if ($size > strlen($pending) - $offset) {
                    break;
                }
                $event = $decoder->decode(substr($pending, $offset, $size), $mode);
                $offset += $size;
                $final = $remaining === 0 && $offset === strlen($pending);
                $allowed = match ($event->type) {
                    EventType::XID, EventType::XA_PREPARE => $final,
                    EventType::TABLE_MAP, EventType::ROWS_QUERY => !$final,
                    EventType::QUERY => true,
                    default => !$final && $event->type->isRows(),
                };
                if (!$allowed) {
                    throw new BinlogException("非法内部事件或事务边界：{$event->type->name}");
                }
                $inner = new Event($event->raw, $event->timestamp, $event->type, $event->typeCode, $event->serverId,
                    $outer->nextPosition, $event->flags, Checksum::NONE, $event->data, $outer->startPosition(), $final);
                if ($final) {
                    // 必须等帧尾校验完成，不能提前把 XID 交给订阅层。
                    $last = $inner;
                } else {
                    yield $inner;
                }
            }
            if ($offset) {
                $pending = substr($pending, $offset);
            }
        }
        if ($remaining || $pending !== '' || !$last) {
            throw new BinlogException('事务载荷截断或缺少终态');
        }
        yield $last;
    }

    private static function plain(Reader $input, int $length): Generator
    {
        while ($length > 0) {
            $n = min(131072, $length);
            yield $input->take($n);
            $length -= $n;
        }
    }
}
