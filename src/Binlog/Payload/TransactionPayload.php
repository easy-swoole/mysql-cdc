<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Payload;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\GroupLength;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\TransactionLimits;
use EasySwoole\Mysqli\Exception\ProtocolException;
use Generator;

/** @internal 物理连续性检查之后展开事务。外层 CRC 已验证，内部事件没有独立 CRC 和确认位置。 */
final class TransactionPayload
{
    private ?Event $head = null;

    public function __construct(private string $file, private readonly ?TransactionLimits $limits)
    {
    }

    /** 只读行流和采集窗口也沿用相同的组头检查。 */
    public static function expand(
        iterable $events, DecodeMode $mode = DecodeMode::FULL, string $file = '', ?TransactionLimits $limits = null,
    ): Generator {
        $payload = new self($file, $limits);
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
            if ($event->type === EventType::ROTATE) {
                $this->file = $event->data->file;
            }
            if (!$event->type->isHeartbeat()) {
                $this->head = $event->type->isGroupHeader() ? $event : null;
            }
            return null;
        }
        $head = $this->head ?? throw new BinlogException('压缩事务缺少组头');
        $this->head = null;
        $end = GroupLength::declaredEnd($head, $this->file);
        if ($end !== null) {
            GroupLength::check($event, $this->file, $end, true);
        }
        return $this->checked($event, $mode, $head);
    }

    private function checked(Event $event, DecodeMode $mode, Event $head): Generator
    {
        try {
            yield from $this->unpack($event, $mode, $head);
        } catch (ProtocolException | BinlogException $e) {
            throw new BinlogException("{$this->file}:{$event->nextPosition} 事务载荷解码失败：" . $e->getMessage(), 0, $e);
        }
    }

    /** @return array{Generator,?int} 数据块和可选的展开长度。 */
    private static function readHeader(Event $outer): array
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
        return [$blocks, $fields[3] ?? null];
    }

    private function unpack(Event $outer, DecodeMode $mode, Event $head): Generator
    {
        [$blocks, $remaining] = self::readHeader($outer);
        if ($remaining !== null) {
            $this->limits?->checkUncompressed($this->file, $head, $remaining);
        }
        $decoder = new EventDecoder(Checksum::NONE);
        $pending = '';
        $size = null;
        foreach ($this->chunks($blocks, $head) as $last => $chunk) {
            if ($remaining !== null) {
                $remaining -= strlen($chunk);
                if ($remaining < 0 || ($last && $remaining !== 0)) {
                    throw new BinlogException('事务载荷与声明的展开长度不匹配');
                }
            }
            $pending .= $chunk;
            $offset = 0;
            while (($available = strlen($pending) - $offset) >= Event::HEADER_LENGTH) {
                if ($size === null) {
                    $size = unpack('V', $pending, $offset + 9)[1];
                    if ($size < Event::HEADER_LENGTH) {
                        throw new BinlogException('内部事件长度错误');
                    }
                    $this->limits?->checkInnerEvent($this->file, $head, $size);
                    if ($remaining !== null && $size - $available > $remaining) {
                        throw new BinlogException('内部事件超出载荷长度');
                    }
                }
                if ($size > $available) {
                    break;
                }
                $event = $decoder->decode(substr($pending, $offset, $size), $mode);
                $offset += $size;
                $size = null;
                $final = $last && $offset === strlen($pending);
                if (!$event->type->isRows() && !in_array($event->type, [
                    EventType::QUERY, EventType::ROWS_QUERY, EventType::TABLE_MAP, EventType::XID, EventType::XA_PREPARE,
                ], true)) {
                    throw new BinlogException("非法内部事件：{$event->type->name}");
                }
                yield new Event($event->raw, $event->timestamp, $event->type, $event->typeCode, $event->serverId,
                    $outer->nextPosition, $event->flags, Checksum::NONE, $event->data, $outer->startPosition(), $final);
                unset($event);
            }
            if ($offset) {
                $pending = substr($pending, $offset);
            }
        }
        if ($pending !== '') {
            throw new BinlogException('事务载荷截断');
        }
    }

    /** 前瞻一个非空块。只有解压器读完帧尾并通过校验，才交出最后一块。 */
    private function chunks(Generator $blocks, Event $head): Generator
    {
        $total = 0;
        $pending = null;
        foreach ($blocks as $chunk) {
            if ($chunk === '') {
                continue;
            }
            $total += strlen($chunk);
            $this->limits?->checkUncompressed($this->file, $head, $total);
            if ($pending !== null) {
                yield false => $pending;
            }
            $pending = $chunk;
        }
        if ($pending === null) {
            throw new BinlogException('事务载荷为空');
        }
        yield true => $pending;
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
