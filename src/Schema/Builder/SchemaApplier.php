<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;
use EasySwoole\MysqlCdc\Schema\DdlDefaults;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CharsetOption;
use EasySwoole\MysqlCdc\Schema\Statement\CreateDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\CreateTable;
use EasySwoole\MysqlCdc\Schema\Statement\DropDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\DropTable;
use EasySwoole\MysqlCdc\Schema\Statement\RenameTable;
use EasySwoole\MysqlCdc\Schema\Statement\SkippedStatement;
use EasySwoole\MysqlCdc\Schema\Statement\TableName;
use EasySwoole\MysqlCdc\Schema\Statement\TruncateTable;
use EasySwoole\MysqlCdc\Schema\Statement\ViewNames;
use EasySwoole\MysqlCdc\Schema\Table;
use EasySwoole\MysqlCdc\SchemaChange;

/** 一次只演进一条语句，库表映射按值传入，只有成功返回才会发布。 */
final class SchemaApplier
{
    public function __construct(
        private readonly SchemaContext $context,
        private readonly DdlDefaults $defaults = new DdlDefaults(),
    ) {
    }

    /**
     * @param array<string,array<string,Table>> $tables
     * @return array{array, array, list<SchemaChange>, array}
     */
    public function apply(DdlStatementInterface $statement, array $tables, array $collations, array $views = []): array
    {
        $context = $this->context;
        $changes = [];
        if ($statement instanceof CreateDatabase) {
            $name = $context->normalize($statement->database);
            if (!isset($tables[$name])) {
                $tables[$name] = [];
                $collations[$name] = $this->collation($statement->options,
                    $this->defaults->serverCollation ?? $context->defaultCollation);
            } elseif (!$statement->optional) {
                throw new SchemaException("数据库已存在：{$name}");
            }
        } elseif ($statement instanceof AlterDatabase) {
            $name = $context->normalize($statement->database ?? $context->database);
            if (!isset($tables[$name])) {
                throw new SchemaException("无法修改数据库默认字符集：{$name}");
            }
            $collations[$name] = $this->collation($statement->options, $collations[$name] ?? $context->defaultCollation);
        } elseif ($statement instanceof DropDatabase) {
            $name = $context->normalize($statement->database);
            if (!isset($tables[$name]) && !$statement->optional) {
                throw new SchemaException("数据库不存在：{$name}");
            }
            foreach ($tables[$name] ?? [] as $table => $schema) {
                $changes[] = new SchemaChange($name, (string) $table, $schema, null, null, null);
            }
            unset($tables[$name], $collations[$name], $views[$name]);
        } elseif ($statement instanceof ViewNames) {
            foreach ($statement->names as $target) {
                [$db, $name] = $this->name($target);
                if ($statement->drop) {
                    unset($views[$db][$name]);
                } else {
                    $tables[$db] ??= [];
                    $views[$db][$name] = true;
                }
            }
        } elseif ($statement instanceof CreateTable) {
            [$db, $name] = $this->name($statement->table);
            if ($statement->optional && isset($views[$db][$name])) {
                return [$tables, $collations, [], $views];
            }
            $before = $tables[$db][$name] ?? null;
            if ($before !== null) {
                if (!$statement->optional) {
                    throw new SchemaException("表已存在：{$db}.{$name}");
                }
            } elseif ($statement->like !== null) {
                $tables[$db][$name] = $this->lookup($tables, $this->name($statement->like));
            } else {
                $default = $this->collation($statement->options, $collations[$db] ?? $context->defaultCollation);
                $editor = new TableEditor($default, $this->defaults, engine: $statement->options->engine);
                $tables[$db][$name] = $editor->build($statement->operations);
            }
            $changes[] = new SchemaChange($before ? $db : null, $before ? $name : null, $before,
                $db, $name, $tables[$db][$name]);
        } elseif ($statement instanceof AlterTable) {
            [$db, $name] = $this->name($statement->table);
            if ($statement->optional && !isset($tables[$db][$name])) {
                return [$tables, $collations, [new SchemaChange(null, null, null, $db, $name, null)], $views];
            }
            $source = $this->lookup($tables, [$db, $name]);
            if ($statement->requiresDefinitionUpdate()) {
                $editor = new TableEditor($collations[$db] ?? $context->defaultCollation, $this->defaults, $source);
                $tables[$db][$name] = $editor->build($statement->operations);
            }
            $target = $statement->renameTarget();
            $destination = $target === null ? [$db, $name] : $this->name($target);
            if ($destination !== [$db, $name]) {
                $this->move($tables, [$db, $name], $destination);
            }
            [$newDb, $newName] = $destination;
            $changes[] = new SchemaChange($db, $name, $source, $newDb, $newName, $tables[$newDb][$newName],
                $statement->exchange?->partition);
            if ($statement->exchange !== null) {
                [$otherDb, $other] = $this->name($statement->exchange->table);
                // 独立演进时对端可以不在仓库。订阅层在应用前校验交换双方。
                $schema = $tables[$otherDb][$other] ?? null;
                $changes[] = new SchemaChange($otherDb, $other, $schema, $otherDb, $other, $schema);
            }
        } elseif ($statement instanceof RenameTable) {
            foreach ($statement->pairs as [$from, $to]) {
                [$db, $old] = $this->name($from);
                [$toDb, $new] = $this->name($to);
                // 同一条语句的后续来源可能是刚刚改出的中间名称。
                if (isset($views[$db][$old])) {
                    unset($views[$db][$old]);
                    $views[$toDb][$new] = true;
                    continue;
                }
                $table = $this->move($tables, [$db, $old], [$toDb, $new]);
                $changes[] = new SchemaChange($db, $old, $table, $toDb, $new, $table);
            }
        } elseif ($statement instanceof DropTable) {
            foreach ($statement->tables as $table) {
                [$db, $name] = $this->name($table);
                $before = $statement->optional ? ($tables[$db][$name] ?? null) : $this->lookup($tables, [$db, $name]);
                $changes[] = new SchemaChange($db, $name, $before, null, null, null);
                unset($tables[$db][$name]);
            }
        } elseif ($statement instanceof TruncateTable) {
            [$db, $name] = $this->name($statement->table);
            $table = $this->lookup($tables, [$db, $name]);
            $changes[] = new SchemaChange($db, $name, $table, $db, $name, $table);
        } elseif (!$statement instanceof SkippedStatement) {
            throw new SchemaException('不支持的结构变更：' . $statement::class);
        }
        return [$tables, $collations, $changes, $views];
    }

    private function collation(CharsetOption $options, int|string $default): string
    {
        return Charset::collation($options->charset, $options->collation, $default, $this->defaults);
    }

    private function name(TableName $table): array
    {
        $db = $table->database ?? $this->context->database;
        if ($db === '') {
            throw new SchemaException('未指定默认数据库');
        }
        return [$this->context->normalize($db), $this->context->normalize($table->name)];
    }

    private function lookup(array $tables, array $source): Table
    {
        [$db, $name] = $source;
        return $tables[$db][$name] ?? throw new SchemaException("表不存在：{$db}.{$name}");
    }

    private function move(array &$tables, array $source, array $target): Table
    {
        [$db, $name] = $source;
        [$toDb, $toName] = $target;
        if (isset($tables[$toDb][$toName])) {
            throw new SchemaException("目标表已经存在：{$toDb}.{$toName}");
        }
        $tables[$toDb][$toName] = $this->lookup($tables, $source);
        unset($tables[$db][$name]);
        return $tables[$toDb][$toName];
    }
}
