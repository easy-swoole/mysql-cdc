<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Sql;

use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\Exception\SqlGenerationException;
use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\IdentifierCase;
use EasySwoole\MysqlCdc\Schema\Table;
use WeakMap;

/** @internal 只缓存结构推导结果。列不反向持有 Table，旧结构释放时缓存自动失效。 */
final class TablePlan
{
    /** @var WeakMap<Table,self> */
    private static WeakMap $plans;

    /** @var array<string,Column> */
    public readonly array $writable;
    /** @var array<int,Column> 按列序号索引 */
    private array $automatic = [];
    /** @var list<list<Column>> */
    private array $keys = [];

    public static function forTable(Table $table): self
    {
        self::$plans ??= new WeakMap();
        return self::$plans[$table] ??= new self($table);
    }

    private function __construct(Table $table)
    {
        $columns = $writable = [];
        foreach ($table->columns() as $column) {
            if ($column->isWritable()) {
                $writable[$column->name] = $column;
                $columns[IdentifierCase::lower($column->name)] = $column;
                if ($column->attributes->onUpdate !== null) {
                    $this->automatic[$column->position] = $column;
                }
            }
        }
        $this->writable = $writable;
        $indexes = $table->indexes();
        if (isset($indexes['PRIMARY'])) {
            $indexes = ['PRIMARY' => $indexes['PRIMARY']] + $indexes;
        }
        foreach ($indexes as $name => $index) {
            if ($name !== 'PRIMARY' && !$index->unique) {
                continue;
            }
            $key = [];
            foreach ($index->columns as $i => $field) {
                if ($field === null || isset($index->prefixes[$i])) {
                    continue 2;
                }
                $column = $columns[IdentifierCase::lower($field)] ?? null;
                if ($column === null || $column->nullable) {
                    continue 2;
                }
                $key[] = $column;
            }
            if ($key) {
                $this->keys[] = $key;
            }
        }
    }

    /** @return list<Column> */
    public function locator(Event $event): array
    {
        $before = $event->getBefore();
        foreach ($this->keys as $key) {
            foreach ($key as $column) {
                if (!isset($before[$column->name])) {
                    continue 2;
                }
            }
            return $key;
        }
        throw new SqlGenerationException('NO_LOCATOR', $event);
    }

    /** 仅合并实际修改列和自动更新时间列，不能单独为自赋值生成 UPDATE。 */
    public function assignments(Event $event, array $changed): array
    {
        $assignments = [];
        foreach ($changed as $name => $_) {
            if (isset($this->writable[$name])) {
                $column = $this->writable[$name];
                $assignments[$column->position] = $column;
            }
        }
        if (!$assignments) {
            throw new SqlGenerationException('NO_WRITABLE_CHANGE', $event);
        }
        $assignments += $this->automatic;
        ksort($assignments);
        return $assignments;
    }
}
