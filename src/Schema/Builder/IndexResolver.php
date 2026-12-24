<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType as Op;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\Index;
use EasySwoole\MysqlCdc\Schema\IndexPart;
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
                $this->addIndex($subject->name, new Index(
                    $subject->unique, $subject->parts,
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
                $this->foreignKeys[] = $subject;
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
            $name = $base = $index->parts[0]->column ?? 'functional_index';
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
            $index->unique, $index->parts, kind: $kind,
            name: $name, implicit: $implicit, explicitAlgorithm: $explicit,
        );
    }

    private function covered(array $columns, ?string $exclude = null): bool
    {
        foreach ($this->indexes as $key => $index) {
            if ((string) $key !== $exclude && $index->canSupportForeignKey($columns)) {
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
        foreach ($this->foreignKeys as $foreignKey) {
            if (!$this->covered($foreignKey->columns)) {
                $parts = array_map(static fn(string $name) => new IndexPart($name), $foreignKey->columns);
                $this->install($foreignKey->implicitIndexName(), IndexBinder::bind(new Index(false, $parts), $final), true);
            }
        }
        foreach ($this->indexes as $key => $index) {
            if ($index->implicit && $this->covered($index->columns(), (string) $key)) {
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
            if (!$index->unique) {
                continue;
            }
            foreach ($index->parts as $part) {
                if (!$part->isFullColumn() || $columns[IdentifierCase::lower($part->column)]->nullable) {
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
            foreach ($index->parts as $i => $part) {
                $name = $part->column;
                if ($name === null) {
                    continue;
                }
                if ($key === $primary) {
                    $keys[$name] = 'PRI';
                } elseif ($i === 0 && ($keys[$name] ?? '') !== 'PRI') {
                    if ($index->unique && !isset($firstUnique[$name])) {
                        $firstUnique[$name] = true;
                        $keys[$name] = count($index->parts) === 1 ? 'UNI' : 'MUL';
                    }
                    $keys[$name] ??= 'MUL';
                }
            }
        }
        return $keys;
    }
}
