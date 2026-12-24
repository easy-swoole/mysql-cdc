<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\DdlDefaults;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType as Op;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum;
use EasySwoole\MysqlCdc\Schema\Index;
use EasySwoole\MysqlCdc\Schema\IndexPart;
use EasySwoole\MysqlCdc\Schema\IdentifierCase;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterOperation;
use EasySwoole\MysqlCdc\Schema\Statement\CharsetOption;
use EasySwoole\MysqlCdc\Schema\Statement\ColumnDefinition;
use EasySwoole\MysqlCdc\Schema\Table;

/** @internal 先确定表级选项，再按原列身份处理变更，最后按最终列序绑定索引。 */
final class TableEditor
{
    /** @var list<ColumnSlot> */
    private array $slots = [];
    /** @var array<string,ColumnSlot> */
    private array $original = [];
    private array $moves = [];
    private readonly IndexResolver $indexes;
    private string $collation;
    private string $engine;

    public function __construct(
        private readonly string $databaseDefault,
        private readonly DdlDefaults $defaults,
        private readonly ?Table $source = null,
        ?string $engine = null,
    ) {
        $this->engine = $engine ?? $source?->engine ?? 'INNODB';
        $this->collation = $source?->collation ?? $databaseDefault;
        if ($source !== null) {
            foreach ($source->columns() as $column) {
                $slot = new ColumnSlot($column, $column);
                $this->slots[] = $slot;
                $this->original[IdentifierCase::lower($column->name)] = $slot;
            }
        }
    }

    /** @param list<AlterOperation> $operations */
    public function build(array $operations): Table
    {
        foreach ($operations as $operation) {
            if ($operation->type === Op::TABLE_OPTIONS) {
                $this->engine = $operation->subject->engine ?? $this->engine;
                $this->options($operation->subject, false);
            } elseif ($operation->type === Op::CONVERT_CHARSET) {
                $this->options($operation->subject, true);
            }
        }
        $this->engine = match ($this->engine) {
            'HEAP' => 'MEMORY',
            'MERGE' => 'MRG_MYISAM',
            default => $this->engine,
        };
        $this->indexes = new IndexResolver($this->source, $this->engine);
        foreach ($operations as $operation) {
            $this->apply($operation);
        }
        return $this->finish();
    }

    private function options(CharsetOption $option, bool $convert): void
    {
        $default = $convert ? $this->databaseDefault : $this->collation;
        $this->collation = Charset::collation($option->charset, $option->collation, $default, $this->defaults);
        if ($convert) {
            foreach ($this->slots as $slot) {
                $slot->column = ColumnResolver::convert($slot->column, $this->collation);
            }
        }
    }

    private function original(string $name, bool $optional = false): ?ColumnSlot
    {
        $slot = $this->original[IdentifierCase::lower($name)] ?? null;
        if ($slot && !$slot->dropped) {
            return $slot;
        }
        if ($optional) {
            return null;
        }
        throw new SchemaException("字段不存在：{$name}");
    }

    private function apply(AlterOperation $operation): void
    {
        $subject = $operation->subject;
        switch ($operation->type) {
            case Op::TABLE_OPTIONS:
            case Op::CONVERT_CHARSET:
            case Op::RENAME_TABLE:
                return;
            case Op::ADD_COLUMN:
                if (!$operation->optional || !$this->original($subject->name, true)) {
                    $this->put($subject);
                }
                return;
            case Op::MODIFY_COLUMN:
            case Op::CHANGE_COLUMN:
                $slot = $this->original($operation->originalName, $operation->optional);
                if ($slot) {
                    $this->put($subject, $slot);
                }
                return;
            case Op::DROP_COLUMN:
                $slot = $this->original($subject, $operation->optional);
                if ($slot) {
                    $slot->dropped = true;
                }
                return;
            case Op::RENAME_COLUMN:
                $slot = $this->original($operation->originalName);
                $slot->column = $slot->column->withName($subject);
                return;
            case Op::SET_INVISIBLE:
                $slot = $this->original($subject);
                $slot->column = $slot->column->withFlags(invisible: $operation->flag);
                return;
            case Op::SET_DEFAULT:
                $slot = $this->original($subject);
                $slot->column = $slot->column->withFlags(generatedDefault: $operation->flag);
                return;
            default:
                $this->indexes->apply($operation);
        }
    }

    private function put(ColumnDefinition $definition, ?ColumnSlot $slot = null): void
    {
        $column = ColumnResolver::resolve($definition, $this->collation, $this->defaults);
        if ($slot === null) {
            $slot = new ColumnSlot(null, $column);
            $this->slots[] = $slot;
        } else {
            $slot->column = $column;
        }
        $slot->implicitTimestampCandidate = $column->columnType->base === ColumnTypeEnum::TIMESTAMP
            && !$this->defaults->explicitDefaultsForTimestamp && !$definition->hasExplicitDefault && !$column->nullable
            && $column->isWritable() && $column->attributes->onUpdate === null;
        if ($definition->first || $definition->after !== null) {
            $this->moves[] = [$slot, $definition->after];
        }
        if ($definition->primary) {
            $this->indexes->addIndex('PRIMARY', new Index(true, [new IndexPart($column->name)]));
        }
        if ($definition->unique) {
            $this->indexes->addIndex(null, new Index(true, [new IndexPart($column->name)]));
        }
    }

    /** @return list<ColumnSlot> AFTER 允许引用稍后由 CHANGE 引入的新名称。 */
    private function orderedSlots(): array
    {
        $byName = [];
        foreach ($this->slots as $slot) {
            if ($slot->dropped) {
                continue;
            }
            $name = IdentifierCase::lower($slot->column->name);
            if (isset($byName[$name])) {
                throw new SchemaException("字段名冲突：{$name}");
            }
            $byName[$name] = $slot;
        }
        $order = array_values($byName);
        foreach ($this->moves as [$slot, $after]) {
            if ($slot->dropped) {
                continue;
            }
            array_splice($order, array_search($slot, $order, true), 1);
            $position = 0;
            if ($after !== null) {
                $target = $byName[IdentifierCase::lower($after)] ?? throw new SchemaException("字段不存在：{$after}");
                $offset = array_search($target, $order, true);
                if ($offset === false) {
                    throw new SchemaException("字段不能位于自身之后：{$after}");
                }
                $position = $offset + 1;
            }
            array_splice($order, $position, 0, [$slot]);
        }
        return $order;
    }

    private function finish(): Table
    {
        $targets = array_fill_keys(array_keys($this->original), null);
        $final = $replaced = [];
        $firstTimestamp = true;
        foreach ($this->orderedSlots() as $slot) {
            $column = $slot->column;
            if ($firstTimestamp && $column->columnType->base === ColumnTypeEnum::TIMESTAMP) {
                $firstTimestamp = false;
                if ($slot->implicitTimestampCandidate) {
                    $fsp = $column->columnType->fsp;
                    $column = $column->withFlags(generatedDefault: true,
                        onUpdate: $fsp ? "CURRENT_TIMESTAMP({$fsp})" : 'CURRENT_TIMESTAMP');
                }
            }
            $name = IdentifierCase::lower($column->name);
            $final[$name] = $column;
            // 新增同名列排在改名的原列之前时，MySQL 会先把旧索引绑定到新列。
            if ($slot->original !== null) {
                $targets[IdentifierCase::lower($slot->original->name)] ??= $column;
            } elseif (isset($this->original[$name]) && !isset($targets[$name])) {
                $targets[$name] = $column;
                $replaced[$name] = $this->original[$name]->original;
            }
        }
        [$indexes, $keys] = $this->indexes->resolve($targets, $final, $replaced);
        $columns = [];
        foreach ($final as $column) {
            $columns[] = $column->withPosition(count($columns) + 1, $keys[$column->name] ?? '');
        }
        return new Table($columns, $this->collation, $indexes, engine: $this->engine);
    }
}
