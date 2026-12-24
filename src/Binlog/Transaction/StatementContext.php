<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Transaction;

use EasySwoole\MysqlCdc\Binlog\Data\NamedRow;
use EasySwoole\MysqlCdc\Binlog\Data\RowsQuery;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\RowDecoder;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\Table;
use Generator;

/** @internal 一条语句可以映射多张表。被过滤的 ID 也必须保留到语句结束。 */
final class StatementContext
{
    private ?RowsQuery $source = null;
    /** @var array<int, null|array{TableMap,Table,list<string>,RowDecoder}> */
    private array $maps = [];

    public function reset(?RowsQuery $source = null): void
    {
        $this->source = $source;
        $this->maps = [];
    }

    public function map(TableMap $map, ?Table $table): void
    {
        $this->maps[$map->tableId] = $table === null ? null
            : [$map, $table, $table->getColumnNames(), new RowDecoder($map, $table)];
    }

    private function mapping(Event $event): ?array
    {
        $id = $event->data->tableId;
        if (!array_key_exists($id, $this->maps)) {
            throw new BinlogException("缺少表 ID {$id} 的 TABLE_MAP");
        }
        $mapping = $this->maps[$id];
        if ($event->data->endsStatement()) {
            $this->reset();
        }
        return $mapping;
    }

    /** 只读行流按需构造 NamedRow，订阅和跳转直接写组装器。 */
    public function rows(Event $event): Generator
    {
        $mapping = $this->mapping($event);
        if ($mapping === null) {
            return;
        }
        [$map, $table, $names, $decoder] = $mapping;
        foreach ($decoder->decode($event) as $row) {
            yield new NamedRow($map->database, $map->table, $table, $event,
                self::named($row->before, $names), self::named($row->after, $names));
        }
    }

    public function collect(Event $event, TransactionAssembler $assembler, string $file, bool $allowPartial): void
    {
        $source = $this->source;
        $mapping = $this->mapping($event);
        if ($mapping === null) {
            return;
        }
        [$map, $table, $names, $decoder] = $mapping;
        foreach ($decoder->decode($event, $allowPartial) as $row) {
            if ($assembler->collectRow($file)) {
                $assembler->add($event, $map, $table, self::named($row->before, $names),
                    self::named($row->after, $names), $source,
                    self::named($row->beforeMembers, $names), self::named($row->afterMembers, $names));
            }
        }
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
