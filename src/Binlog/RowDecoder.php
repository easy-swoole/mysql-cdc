<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Binlog\Data\RowChange;
use EasySwoole\MysqlCdc\Binlog\Data\TableMap;
use EasySwoole\MysqlCdc\Binlog\Field\Field;
use EasySwoole\MysqlCdc\Binlog\Field\BinaryJson;
use EasySwoole\MysqlCdc\Binlog\Field\FieldType;
use EasySwoole\MysqlCdc\Binlog\Field\JsonContainer;
use EasySwoole\MysqlCdc\Binlog\Field\JsonDiff;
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
        if (!$event->type->isRows()) {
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
        $partial = $event->type === EventType::PARTIAL_UPDATE_ROWS;
        if ($partial) {
            $json = array_keys(array_filter($this->fields, static fn(Field $f) => $f->type === FieldType::JSON));
        }
        while ($input->remaining()) {
            if ($partial) {
                yield $this->partialRow($input, $first, $second, $json, $rows->afterBitmap);
                continue;
            }
            $members = $afterMembers = [];
            $image = $this->image($input, $first, $members);
            if ($event->type === EventType::WRITE_ROWS) {
                yield new RowChange(null, $image, afterMembers: $members);
            } else {
                $after = $second === null ? null : $this->image($input, $second, $afterMembers);
                yield new RowChange($image, $after, $members, $afterMembers);
            }
        }
    }

    /** 只为带差异的列保留可修改树。临时游标和树在交出每一行前释放。 */
    private function partialRow(Reader $input, array $first, array $second, array $json, string $afterBitmap): RowChange
    {
        $beforeMembers = $afterMembers = [];
        $before = $this->image($input, $first, $beforeMembers, deferJson: true);
        $changes = $this->changes($input, $json, $afterBitmap, $before);
        foreach ($json as $index) {
            if (!isset($before[$index])) {
                continue;
            }
            try {
                $bytes = $this->fields[$index]->jsonBytes($before[$index]);
                if (isset($changes[$index])) {
                    $node = $changes[$index] = BinaryJson::parse($bytes);
                    $before[$index] = $node instanceof JsonContainer ? $node->render() : $node;
                } else {
                    $before[$index] = BinaryJson::decode($bytes);
                }
                unset($bytes);
            } catch (ProtocolException | BinlogException | \JsonException $error) {
                throw $this->columnFailure($index, $error);
            }
        }
        $after = $this->image($input, $second, $afterMembers, changes: $changes);
        return new RowChange($before, $after, $beforeMembers, $afterMembers);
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

    /** 位图覆盖全表 JSON 列，与两侧镜像各自的列位图、NULL 位图相互独立。 */
    private function changes(Reader $input, array $json, string $afterBitmap, array $before): array
    {
        try {
            $options = $input->length();
            if ($options === 0) {
                return [];
            }
            if ($options !== 1) {
                throw new BinlogException('未知的局部更新选项');
            }
            $bits = $input->take(intdiv(count($json) + 7, 8));
        } catch (ProtocolException $error) {
            throw new BinlogException('局部更新选项或位图截断', 0, $error);
        }
        $changes = [];
        foreach ($json as $bit => $column) {
            if (ord($bits[intdiv($bit, 8)]) & (1 << ($bit % 8))) {
                if (!isset($before[$column])
                    || !(ord($afterBitmap[intdiv($column, 8)]) & (1 << ($column % 8)))) {
                    throw new BinlogException("JSON 差异缺少完整旧值或目标列 {$column}");
                }
                $changes[$column] = true;
            }
        }
        return $changes;
    }

    private function image(
        Reader $input, array $columns, array &$members, bool $deferJson = false, array $changes = [],
    ): array {
        $image = [];
        $index = null;
        try {
            // NULL 位图只统计当前镜像中实际出现的列，UPDATE 前后需要分别读取。
            $nulls = $input->take(intdiv(count($columns) + 7, 8));
            foreach ($columns as $bit => $index) {
                $null = ord($nulls[intdiv($bit, 8)]) & (1 << ($bit % 8));
                $field = $this->fields[$index];
                if (isset($changes[$index])) {
                    if ($null) {
                        throw new BinlogException('JSON 差异不能同时为 SQL NULL');
                    }
                    $image[$index] = JsonDiff::apply($changes[$index], $field->jsonBytes($input));
                } elseif ($deferJson && !$null && $field->type === FieldType::JSON) {
                    $image[$index] = $field->deferJson($input);
                } elseif ($null) {
                    $image[$index] = null;
                } else {
                    $image[$index] = $field->read($input, $member);
                    if ($member !== null) {
                        $members[$index] = $member;
                    }
                }
            }
        } catch (ProtocolException | BinlogException | \JsonException $error) {
            throw $this->columnFailure($index, $error);
        }
        return $image;
    }

    private function columnFailure(?int $index, \Throwable $error): BinlogException
    {
        $where = $index === null ? 'NULL 位图' : "列 {$index}";
        return new BinlogException("{$this->map->database}.{$this->map->table} {$where} 解码失败："
            . $error->getMessage(), 0, $error);
    }
}
