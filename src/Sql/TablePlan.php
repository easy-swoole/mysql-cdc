<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Sql;

use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\Exception\SqlGenerationException;
use EasySwoole\MysqlCdc\Schema\Column;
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
    /** @var list<Column> */
    private array $primaryKey = [];
    private ?string $insertColumns = null;

    public static function forTable(Table $table): self
    {
        self::$plans ??= new WeakMap();
        return self::$plans[$table] ??= new self($table);
    }

    private function __construct(Table $table)
    {
        $writable = [];
        foreach ($table->columns() as $column) {
            if ($column->isWritable()) {
                $writable[$column->name] = $column;
                if ($column->attributes->onUpdate !== null) {
                    $this->automatic[$column->position] = $column;
                }
            }
        }
        $this->writable = $writable;
        foreach ($table->primaryKey as $part) {
            $column = $writable[$part->column] ?? null;
            if (!$part->isFullColumn() || $column === null || $column->nullable) {
                $this->primaryKey = [];
                break;
            }
            $this->primaryKey[] = $column;
        }
    }

    public static function quote(string $name): string
    {
        return '`' . str_replace('`', '``', $name) . '`';
    }

    /** LIKE 和改名可以共享 Table，目标库表名和参数表达式仍由每行决定。 */
    public function insertColumns(): string
    {
        if ($this->insertColumns === null) {
            $names = [];
            foreach ($this->writable as $column) {
                $names[] = self::quote($column->name);
            }
            $this->insertColumns = implode(', ', $names);
        }
        return $this->insertColumns;
    }

    /**
     * 显式列名只对这一次调用有效，正向与逆向都只读当前 before。
     * @param list<string>|null $locator
     * @return list<Column>
     */
    public function locator(Event $event, ?array $locator): array
    {
        $key = $this->primaryKey;
        if ($locator !== null) {
            $key = [];
            foreach ($locator as $name) {
                $key[] = $this->writable[$name] ?? throw new SqlGenerationException('NO_LOCATOR', $event, $name);
            }
        }
        if (!$key) {
            throw new SqlGenerationException('NO_LOCATOR', $event);
        }
        $before = $event->getBefore();
        foreach ($key as $column) {
            if (!isset($before[$column->name])) {
                throw new SqlGenerationException('NO_LOCATOR', $event, $column->name);
            }
        }
        return $key;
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
