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

    private SubscriptionSchema $schema;
    private string $file;
    private ?int $version = null;
    private StatementContext $statement;

    public function __construct(
        Checkpoint|StartupSnapshot $checkpoint, private readonly bool $checkCascades = false,
        private readonly TableFilter $filter = new TableFilter(),
    ) {
        $this->snapshot = StartupSnapshot::from($checkpoint);
        $this->schema = new SubscriptionSchema($this->snapshot, $this->checkCascades, $this->filter);
        $this->file = $this->snapshot->checkpoint->file;
        $this->statement = new StatementContext();
    }

    /** @return Generator<int, NamedRow> */
    public function decode(iterable $events, ?TransactionLimits $limits = null): Generator
    {
        $decoder = new self($this->snapshot, $this->checkCascades, $this->filter);
        foreach (TransactionPayload::expand($events, file: $decoder->file, limits: $limits) as $event) {
            if ($event->type->isRows()) {
                try {
                    foreach ($decoder->statement->rows($event) as $row) {
                        yield $row;
                    }
                    unset($row);
                } catch (SchemaException | BinlogException $error) {
                    throw $decoder->failure($event, $error);
                }
            } else {
                $decoder->control($event, null);
            }
            unset($event);
        }
    }

    /** @internal 离线组装完整事务，空事务同样保留。 */
    public function transactions(iterable $events): Generator
    {
        $decoder = new self($this->snapshot, $this->checkCascades, $this->filter);
        $assembler = new TransactionAssembler($this->snapshot->checkpoint->serverUuid, null, new BufferOptions(), true);
        foreach (TransactionPayload::expand($events) as $event) {
            $transaction = $decoder->accept($event, $assembler);
            if ($transaction !== null) {
                yield $transaction;
            }
            unset($transaction, $event);
        }
        $assembler->finish();
    }

    /** 单个逻辑事件只在完整组尾返回一次事务。 */
    public function accept(Event $event, TransactionAssembler $assembler, bool $allowPartial = true): ?Transaction
    {
        if (!$event->type->isRows()) {
            return $this->control($event, $assembler);
        }
        try {
            $this->statement->collect($event, $assembler, $this->file, $allowPartial);
            return null;
        } catch (SchemaException | BinlogException $error) {
            throw $this->failure($event, $error);
        }
    }

    private function control(Event $event, ?TransactionAssembler $assembler): ?Transaction
    {
        $data = $event->data;
        try {
            if ($event->type->isGroupHeader()) {
                $this->statement->reset();
                return $assembler?->accept($event, $this->file);
            }
            switch ($event->type) {
                case EventType::ROTATE:
                    $this->file = $data->file;
                    $this->version = null;
                    $this->statement->reset();
                    break;
                case EventType::FORMAT_DESCRIPTION:
                    $this->version = ServerVersion::number($data->serverVersion)
                        ?? throw new BinlogException("无法识别源版本：{$data->serverVersion}");
                    $this->statement->reset();
                    break;
                case EventType::QUERY:
                    $this->statement->reset();
                    $query = $this->schema->apply($data, $this->version, $event->timestamp);
                    $tx = $assembler?->query($event, $this->file, $query);
                    if ($assembler && $event->payloadLast && !$tx) {
                        throw new BinlogException('压缩事务未在最后的 QUERY 结束');
                    }
                    return $tx;
                case EventType::ROWS_QUERY:
                    $this->statement->reset($data);
                    return null;
                case EventType::TABLE_MAP:
                    $this->statement->map($data, $this->schema->table($data));
                    break;
                case EventType::XA_PREPARE:
                case EventType::XID:
                case EventType::STOP:
                    $this->statement->reset();
                    break;
                case EventType::HEARTBEAT:
                case EventType::HEARTBEAT_V2:
                case EventType::PREVIOUS_GTIDS:
                case EventType::IGNORABLE:
                case EventType::TRANSACTION_CONTEXT:
                case EventType::VIEW_CHANGE:
                    break;
                default:
                    throw new BinlogException("不支持的行流事件类型：{$event->typeCode}");
            }
            return $assembler?->accept($event, $this->file);
        } catch (SchemaException | BinlogException $error) {
            throw $this->failure($event, $error);
        }
    }

    private function failure(Event $event, \Throwable $error): BinlogException
    {
        return new BinlogException("{$this->file} {$event->type->name} 下一位置 {$event->nextPosition}："
            . $error->getMessage(), 0, $error);
    }
}
