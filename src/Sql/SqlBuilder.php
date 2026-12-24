<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Sql;

use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\SqlGenerationException;
use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum;
use EasySwoole\MysqlCdc\Sql;

/** @internal 在拼接时记录参数位置，避免把标识符内的问号解释成占位符。 */
final class SqlBuilder
{
    private string $sql = '';
    private array $parameters = [];
    private array $offsets = [];

    private function __construct(private readonly Event $event, private readonly TablePlan $plan)
    {
    }

    /** @param list<string>|null $locator */
    public static function build(Event $event, ?array $locator = null): Sql
    {
        $type = $event->getType();
        if ($type === EventType::DDL) {
            return new Sql($type, $event->getSql(), [], []);
        }
        $builder = new self($event, TablePlan::forTable($event->getSchema()));
        $target = self::quote($event->getDatabase()) . '.' . self::quote($event->getTable());
        if ($type === EventType::INSERT) {
            $builder->insert($target);
        } else {
            if ($type === EventType::UPDATE) {
                $builder->update($target);
            } else {
                $builder->sql = "DELETE FROM {$target}";
            }
            foreach ($builder->plan->locator($event, $locator) as $i => $column) {
                $builder->sql .= $i ? ' AND ' : ' WHERE ';
                $builder->appendPredicate($column);
            }
        }
        return new Sql($type, $builder->sql, $builder->parameters, $builder->offsets);
    }

    private static function quote(string $name): string
    {
        return '`' . str_replace('`', '``', $name) . '`';
    }

    private function appendPredicate(Column $column): void
    {
        $field = self::quote($column->name);
        $type = $column->columnType;
        // 超过 53 位的 SET 掩码在隐式比较中可能舍入，定位时两侧都按无符号整数比较。
        if ($type->base === ColumnTypeEnum::SET && count($type->members) > 53) {
            $field = "CAST({$field} AS UNSIGNED)";
        }
        $this->sql .= $field . ' = ';
        $this->value($column, true);
    }

    private function value(Column $column, bool $locator = false): void
    {
        $image = $locator ? $this->event->getBefore() : $this->event->getAfter();
        if (!array_key_exists($column->name, $image)) {
            throw new SqlGenerationException('MISSING_VALUE', $this->event, $column->name);
        }
        [$expression, $value] = ValueEncoder::encode($this->event, $column, $image[$column->name], $locator);
        $this->offsets[] = strlen($this->sql) + strpos($expression, '?');
        $this->parameters[] = $value;
        $this->sql .= $expression;
    }

    private function insert(string $target): void
    {
        $columns = array_values($this->plan->writable);
        $names = array_map(static fn(Column $column) => self::quote($column->name), $columns);
        $this->sql = "INSERT INTO {$target} (" . implode(', ', $names) . ') VALUES (';
        foreach ($columns as $i => $column) {
            $this->sql .= $i ? ', ' : '';
            $this->value($column);
        }
        $this->sql .= ')';
    }

    private function update(string $target): void
    {
        $changed = array_fill_keys($this->event->getChangedColumns(), true);
        $columns = $this->plan->assignments($this->event, $changed);
        $this->sql = "UPDATE {$target} SET ";
        $separator = '';
        foreach ($columns as $column) {
            $name = $column->name;
            $this->sql .= $separator . self::quote($name) . ' = ';
            if (isset($changed[$name]) || !array_key_exists($name, $this->event->getAfter())) {
                $this->value($column);
            } else {
                $this->sql .= self::quote($name);
            }
            $separator = ', ';
        }
    }
}
