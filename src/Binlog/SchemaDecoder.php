<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\NamedRow;
use EasySwoole\MysqlCdc\Binlog\Payload\TransactionPayload;
use EasySwoole\MysqlCdc\Binlog\Transaction\StatementContext;
use EasySwoole\MysqlCdc\Binlog\Transaction\TransactionAssembler;
use EasySwoole\MysqlCdc\Binlog\Transaction\TransactionBoundary;
use EasySwoole\MysqlCdc\Binlog\Transaction\XaCommand;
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

    /** @return Generator<int, NamedRow> 独立解码允许只提供单条语句的表映射和行。 */
    public function decode(iterable $events, ?TransactionLimits $limits = null): Generator
    {
        return $this->rows($events, $limits, false);
    }

    /** @return Generator<int, NamedRow> 完整复制流在自然结束时检查组尾。 */
    public function stream(iterable $events, ?TransactionLimits $limits = null): Generator
    {
        return $this->rows($events, $limits, true);
    }

    private function rows(iterable $events, ?TransactionLimits $limits, bool $complete): Generator
    {
        $boundary = new TransactionBoundary();
        $decoder = new self($this->snapshot, $this->checkCascades, $this->filter);
        foreach (TransactionPayload::expand($events, file: $decoder->file, limits: $limits) as $event) {
            // 独立解码中遇到完整载荷时，仍须逐条验证内部边界。
            $check = $complete || $event->payloadLast !== null ? $boundary : null;
            if ($event->type->isRows()) {
                try {
                    $check?->accept($event, $decoder->file);
                    foreach ($decoder->statement->rows($event) as $row) {
                        yield $row;
                    }
                    unset($row);
                } catch (SchemaException | BinlogException $error) {
                    throw $decoder->failure($event, $error);
                }
            } else {
                $decoder->control($event, null, $check);
            }
            unset($event);
        }
        $boundary->finish();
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
            $assembler->accept($event, $this->file);
            $this->statement->collect($event, $assembler, $this->file, $allowPartial);
            return null;
        } catch (SchemaException | BinlogException $error) {
            throw $this->failure($event, $error);
        }
    }

    private function control(
        Event $event, ?TransactionAssembler $assembler, ?TransactionBoundary $check = null,
    ): ?Transaction {
        $data = $event->data;
        try {
            if ($event->type !== EventType::QUERY) {
                $check?->accept($event, $this->file);
            }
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
                    $check?->accept($event, $this->file,
                        $query instanceof QueryKind || $query instanceof XaCommand ? $query : null);
                    return $assembler?->accept($event, $this->file, $query);
                case EventType::ROWS_QUERY:
                    $this->statement->reset($data);
                    break;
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
