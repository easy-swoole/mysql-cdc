<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType as Op;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\Index;
use EasySwoole\MysqlCdc\Schema\IdentifierCase;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterOperation;
use EasySwoole\MysqlCdc\Schema\Table;

/** @internal 原索引与新增索引分开绑定，最后计算主键和 COLUMN_KEY。 */
final class IndexResolver
{
    private array $indexes;
    private array $indexNames = [];
    private array $additions = [];
    private array $foreignKeys = [];

    public function __construct(?Table $source, private readonly string $engine)
    {
        $this->indexes = $source?->indexes() ?? [];
    }

    public function apply(AlterOperation $operation): void
    {
        $subject = $operation->subject;
        switch ($operation->type) {
            case Op::ADD_INDEX:
                if ($operation->optional && $subject->name !== null && $this->hasIndex($subject->name)) {
                    return;
                }
                $prefixes = $subject->kind === IndexType::SPATIAL
                    ? array_fill(0, count($subject->columns), 32) : $subject->prefixes;
                $this->addIndex($subject->name, new Index(
                    $subject->unique, $subject->columns, $prefixes,
                    kind: $subject->kind, explicitAlgorithm: $subject->explicitAlgorithm,
                ));
                return;
            case Op::DROP_INDEX:
                if (!$operation->optional || $this->hasIndex($subject)) {
                    $this->dropIndex($subject);
                }
                return;
            case Op::RENAME_INDEX:
                $this->renameIndex($operation->originalName, $subject);
                return;
            case Op::ADD_FOREIGN_KEY:
                $this->foreignKey($subject->name, $subject->columns);
                return;
            case Op::DROP_CONSTRAINT:
                if ($this->hasIndex($subject)) {
                    throw new SchemaException('不能仅按约束名推断删除的索引');
                }
                return;
            default:
                throw new SchemaException('无法应用索引操作：' . $operation->type->name);
        }
    }

    private function hasIndex(string $name): bool
    {
        return $this->indexKey($name) !== null;
    }

    private function indexKey(string $name): int|string|null
    {
        $target = IdentifierCase::lower($name);
        foreach ($this->indexes as $key => $_) {
            if (IdentifierCase::lower((string) $key) === $target) {
                return $key;
            }
        }
        return null;
    }

    private function renameIndex(string $old, string $new): void
    {
        // 同一条 ALTER 可以交换两个索引名，DROP 仍然使用原索引名。
        if (!$this->hasIndex($old)) {
            throw new SchemaException("索引不存在：{$old}");
        }
        $this->indexNames[IdentifierCase::lower($old)] = $new;
    }

    private function dropIndex(string $name): void
    {
        $key = $this->indexKey($name) ?? throw new SchemaException("索引不存在：{$name}");
        unset($this->indexes[$key]);
    }

    public function addIndex(?string $name, Index $index): void
    {
        $this->additions[] = [$name, $index];
    }

    private function install(?string $name, Index $index, bool $implicit = false): void
    {
        if ($name === null) {
            $name = $base = $index->columns[0] ?? 'functional_index';
            for ($i = 2; $this->hasIndex($name); ++$i) {
                $name = $base . '_' . $i;
            }
        }
        if ($this->hasIndex($name)) {
            throw new SchemaException("重复索引：{$name}");
        }
        // 切换引擎时重新计算默认索引。InnoDB 和 MyISAM 不保留不支持的 USING HASH。
        $kind = $index->kind;
        $explicit = $index->explicitAlgorithm;
        if ($kind === IndexType::BTREE || $kind === IndexType::HASH) {
            $memory = $this->engine === 'MEMORY';
            if (!$explicit || ($kind === IndexType::HASH && !$memory)) {
                $kind = $memory ? IndexType::HASH : IndexType::BTREE;
                $explicit = false;
            }
        } else {
            $explicit = false;
        }
        $this->indexes[$name] = new Index(
            $index->unique, $index->columns, $index->prefixes, kind: $kind,
            name: $name, implicit: $implicit, explicitAlgorithm: $explicit,
        );
    }

    private function foreignKey(?string $name, array $columns): void
    {
        $this->foreignKeys[] = [$name, $columns];
    }

    private function covered(array $columns, ?string $exclude = null): bool
    {
        foreach ($this->indexes as $key => $index) {
            if ((string) $key !== $exclude && $index->covers($columns)) {
                return true;
            }
        }
        return false;
    }

    public function resolve(array $targets, array $final, array $replaced): array
    {
        $previous = $this->indexes;
        $this->indexes = [];
        foreach ($previous as $key => $index) {
            $bound = IndexBinder::bind($index, $targets, $replaced);
            if ($bound !== null) {
                // RENAME INDEX 即使指定原名，也会使 MySQL 保留该键，不再由覆盖索引淘汰。
                $renamed = $this->indexNames[IdentifierCase::lower((string) $key)] ?? null;
                $this->install($renamed ?? (string) $key, $bound, $renamed === null && $index->implicit);
            }
        }
        foreach ($this->additions as [$name, $index]) {
            $this->install($name, IndexBinder::bind($index, $final));
        }
        foreach ($this->foreignKeys as [$name, $columns]) {
            if (!$this->covered($columns)) {
                $this->install($name, IndexBinder::bind(new Index(false, $columns), $final), true);
            }
        }
        foreach ($this->indexes as $key => $index) {
            if ($index->implicit && $this->covered($index->columns, (string) $key)) {
                $this->dropIndex((string) $key);
            }
        }
        return [$this->indexes, $this->columnKeys($final)];
    }

    /** 无显式主键时，MySQL 把首个所有列均非空的完整唯一索引显示为 PRI。 */
    private function displayPrimary(array $columns): string|int|null
    {
        if (isset($this->indexes['PRIMARY'])) {
            return 'PRIMARY';
        }
        foreach ($this->indexes as $key => $index) {
            if (!$index->unique || $index->prefixes) {
                continue;
            }
            foreach ($index->columns as $name) {
                if ($name === null || $columns[IdentifierCase::lower($name)]->nullable) {
                    continue 2;
                }
            }
            return $key;
        }
        return null;
    }

    private function columnKeys(array $columns): array
    {
        $primary = $this->displayPrimary($columns);
        $keys = $firstUnique = [];
        foreach ($this->indexes as $key => $index) {
            foreach ($index->columns as $i => $name) {
                if ($name === null) {
                    continue;
                }
                if ($key === $primary) {
                    $keys[$name] = 'PRI';
                } elseif ($i === 0 && ($keys[$name] ?? '') !== 'PRI') {
                    if ($index->unique && !isset($firstUnique[$name])) {
                        $firstUnique[$name] = true;
                        $keys[$name] = count($index->columns) === 1 ? 'UNI' : 'MUL';
                    }
                    $keys[$name] ??= 'MUL';
                }
            }
        }
        return $keys;
    }
}
