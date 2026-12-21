<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\RowChange;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Binlog\Field\Field;
use EasySwoole\MysqlCdc\Binlog\Field\Layout;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\Table;
use EasySwoole\Mysqli\Exception\ProtocolException;
use Generator;

/** 从一份 TABLE_MAP 解码后续行事件。调用方在收到新映射时更换实例。 */
final class RowDecoder
{
    /** @var list<Field> */
    private readonly array $fields;

    public function __construct(private readonly TableMap $map, ?Table $schema = null)
    {
        try {
            $this->fields = Layout::parse($map, $schema);
        } catch (ProtocolException $error) {
            throw new BinlogException("{$map->database}.{$map->table} 列元数据截断", 0, $error);
        }
    }

    /** @return Generator<int,RowChange> */
    public function decode(Event $event, bool $allowPartialRowImages = true): Generator
    {
        if (!in_array($event->type, [EventType::WRITE_ROWS, EventType::UPDATE_ROWS, EventType::DELETE_ROWS], true)) {
            throw new BinlogException("不支持的行事件：{$event->type->name}");
        }
        $rows = $event->data;
        if ($rows->tableId !== $this->map->tableId || $rows->columnCount !== $this->map->columnCount) {
            throw new BinlogException('行事件与 TABLE_MAP 不匹配');
        }
        $first = $this->present($rows->columnsBitmap);
        $second = $rows->afterBitmap === null ? null : $this->present($rows->afterBitmap);
        if (!$first && !$second) {
            throw new BinlogException('行事件未包含任何列');
        }
        // 同一 ROWS 事件共用列位图，SQL NULL 仍按每行的 NULL 位图读取。
        if (!$allowPartialRowImages && (count($first) !== $rows->columnCount
            || ($second !== null && count($second) !== $rows->columnCount))) {
            throw new BinlogException("{$this->map->database}.{$this->map->table} 行镜像不完整");
        }
        $input = new Reader($rows->rowBytes);
        while ($input->remaining()) {
            $image = $this->image($input, $first);
            yield match ($event->type) {
                EventType::WRITE_ROWS => new RowChange(null, $image),
                EventType::DELETE_ROWS => new RowChange($image, null),
                EventType::UPDATE_ROWS => new RowChange($image, $this->image($input, $second)),
            };
        }
    }

    private function present(string $bitmap): array
    {
        $columns = [];
        for ($index = 0; $index < $this->map->columnCount; ++$index) {
            if (ord($bitmap[intdiv($index, 8)]) & (1 << ($index % 8))) {
                $columns[] = $index;
            }
        }
        return $columns;
    }

    private function image(Reader $input, array $columns): array
    {
        $image = [];
        $index = null;
        try {
            // NULL 位图只统计当前镜像中实际出现的列，UPDATE 前后需要分别读取。
            $nulls = $input->take(intdiv(count($columns) + 7, 8));
            foreach ($columns as $bit => $index) {
                $null = ord($nulls[intdiv($bit, 8)]) & (1 << ($bit % 8));
                $image[$index] = $null ? null : $this->fields[$index]->read($input);
            }
        } catch (ProtocolException | BinlogException | \JsonException $error) {
            $where = $index === null ? 'NULL 位图' : "列 {$index}";
            throw new BinlogException("{$this->map->database}.{$this->map->table} {$where} 解码失败："
                . $error->getMessage(), 0, $error);
        }
        return $image;
    }
}
