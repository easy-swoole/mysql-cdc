<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\NamedRow;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\StartupSnapshot;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionLimits;
use Generator;

/** 每次重放独立加载断点结构。DDL 与行事件共用一个按日志顺序前进的迭代器。 */
final class SchemaDecoder
{
    private readonly StartupSnapshot $snapshot;

    public function __construct(
        Checkpoint|StartupSnapshot $checkpoint, private readonly bool $checkCascades = false,
        private readonly TableFilter $filter = new TableFilter(),
    ) {
        $this->snapshot = StartupSnapshot::from($checkpoint);
    }

    /**
     * @param iterable<Event> $events 从断点开始的完整事件流
     * @return Generator<int, NamedRow>
     */
    public function decode(iterable $events): Generator
    {
        return $this->read($events, null);
    }

    /**
     * @internal 仅在事务边界产出结果，空事务供订阅层推进位点。
     * @return Generator<int, Transaction>
     */
    public function transactions(iterable $events): Generator
    {
        foreach ($this->stream($events) as $item) {
            if ($item instanceof Transaction) {
                yield $item;
            }
        }
    }

    /**
     * @internal 每条事件经事务边界检查后交还订阅层。事务末尾用组装结果替换原事件。
     * @return Generator<int, Event|Transaction>
     */
    public function stream(
        iterable $events, bool $allowPartialRowImages = true, ?TransactionLimits $limits = null,
        BufferOptions $buffer = new BufferOptions(), bool $collectOrdinaryRows = true,
    ): Generator {
        $assembler = new TransactionAssembler($this->snapshot->checkpoint->serverUuid, $limits, $buffer, $collectOrdinaryRows);
        return $this->read($events, $assembler, $allowPartialRowImages);
    }

    private function read(
        iterable $events, ?TransactionAssembler $assembler, bool $allowPartialRowImages = true,
    ): Generator {
        $schema = new SubscriptionSchema($this->snapshot, $this->checkCascades, $this->filter);
        $file = $this->snapshot->checkpoint->file;
        $version = null;
        $maps = [];
        foreach (TransactionPayload::expand($events) as $event) {
            $data = $event->data;
            try {
                $assembler?->checkSize($event, $file);
                switch ($event->type) {
                    case EventType::ROTATE:
                        $file = $data->file;
                        $version = null;
                        $maps = [];
                        break;
                    case EventType::FORMAT_DESCRIPTION:
                        $version = ServerVersion::number($data->serverVersion)
                            ?? throw new BinlogException("无法识别源版本：{$data->serverVersion}");
                        $maps = [];
                        break;
                    case EventType::QUERY:
                        $maps = [];
                        $query = $schema->apply($data, $version, $event->timestamp);
                        if ($assembler !== null) {
                            $tx = $assembler->query($event, $file, $query);
                            if ($event->payloadLast && !$tx) {
                                throw new BinlogException('压缩事务未在最后的 QUERY 结束');
                            }
                            yield $tx ?? $event;
                        }
                        continue 2;
                    case EventType::TABLE_MAP:
                        // 同一语句可以涉及多张表。保留被过滤表的 ID，以区分未订阅和缺失的 ID。
                        $table = $schema->table($data);
                        $maps[$data->tableId] = $table === null ? null
                            : [$data, $table, $table->getColumnNames(), new RowDecoder($data, $table)];
                        break;
                    case EventType::WRITE_ROWS:
                    case EventType::UPDATE_ROWS:
                    case EventType::PARTIAL_UPDATE_ROWS:
                    case EventType::DELETE_ROWS:
                        if (!array_key_exists($data->tableId, $maps)) {
                            throw new BinlogException("缺少表 ID {$data->tableId} 的 TABLE_MAP");
                        }
                        if ($maps[$data->tableId] !== null) {
                            [$map, $table, $names, $decoder] = $maps[$data->tableId];
                            foreach ($decoder->decode($event, $allowPartialRowImages) as $row) {
                                if ($assembler !== null && !$assembler->collectRow($file)) {
                                    continue;
                                }
                                $before = self::named($row->before, $names);
                                $after = self::named($row->after, $names);
                                if ($assembler === null) {
                                    yield new NamedRow($map->database, $map->table, $table, $event, $before, $after);
                                } else {
                                    $assembler->add($event, $map, $table, $before, $after);
                                }
                            }
                        }
                        if ($data->endsStatement()) {
                            $maps = [];
                        }
                        break;
                    case EventType::XA_PREPARE:
                    case EventType::XID:
                    case EventType::GTID:
                    case EventType::GTID_TAGGED:
                    case EventType::ANONYMOUS_GTID:
                    case EventType::STOP:
                        $maps = [];
                        break;
                    case EventType::HEARTBEAT:
                    case EventType::HEARTBEAT_V2:
                    case EventType::PREVIOUS_GTIDS:
                    case EventType::ROWS_QUERY:
                    case EventType::IGNORABLE:
                    case EventType::TRANSACTION_CONTEXT:
                    case EventType::VIEW_CHANGE:
                        break;
                    default:
                        throw new BinlogException("不支持的行流事件类型：{$event->typeCode}");
                }
                if ($assembler !== null) {
                    yield $assembler->accept($event, $file) ?? $event;
                }
            } catch (SchemaException | BinlogException $error) {
                throw new BinlogException("{$file} {$event->type->name} 下一位置 {$event->nextPosition}："
                    . $error->getMessage(), 0, $error);
            }
        }
        $assembler?->finish();
    }

    private static function named(?array $image, array $names): ?array
    {
        if ($image === null) {
            return null;
        }
        $values = [];
        foreach ($image as $index => $value) {
            $values[$names[$index]] = $value;
        }
        return $values;
    }
}
