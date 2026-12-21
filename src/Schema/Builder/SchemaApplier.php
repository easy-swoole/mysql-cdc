<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CharsetOption;
use EasySwoole\MysqlCdc\Schema\Statement\CreateDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\CreateTable;
use EasySwoole\MysqlCdc\Schema\Statement\DdlStatement;
use EasySwoole\MysqlCdc\Schema\Statement\DropDatabase;
use EasySwoole\MysqlCdc\Schema\Statement\DropTable;
use EasySwoole\MysqlCdc\Schema\Statement\RenameTable;
use EasySwoole\MysqlCdc\Schema\Statement\SkippedStatement;
use EasySwoole\MysqlCdc\Schema\Statement\TableName;
use EasySwoole\MysqlCdc\Schema\Statement\TruncateTable;
use EasySwoole\MysqlCdc\Schema\Table;

/** 一次只演进一条语句，库表映射按值传入，只有成功返回才会发布。 */
final class SchemaApplier
{
    public function __construct(private readonly SchemaContext $context)
    {
    }

    /** @param array<string,array<string,Table>> $tables */
    public function apply(DdlStatement $statement, array $tables, array $collations): array
    {
        $context = $this->context;
        if ($statement instanceof CreateDatabase) {
            $name = $context->normalize($statement->database);
            if (!isset($tables[$name])) {
                $tables[$name] = [];
                $collations[$name] = $this->collation($statement->options, $context->defaultCollation);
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
            unset($tables[$name], $collations[$name]);
        } elseif ($statement instanceof CreateTable) {
            [$db, $name] = $this->name($statement->table);
            if (isset($tables[$db][$name])) {
                if (!$statement->optional) {
                    throw new SchemaException("表已存在：{$db}.{$name}");
                }
            } elseif ($statement->like !== null) {
                $tables[$db][$name] = $this->lookup($tables, $this->name($statement->like));
            } else {
                $default = $this->collation($statement->options, $collations[$db] ?? $context->defaultCollation);
                $editor = new TableEditor($default, engine: $statement->options->engine);
                $tables[$db][$name] = $editor->build($statement->operations);
            }
        } elseif ($statement instanceof AlterTable) {
            [$db, $name] = $this->name($statement->table);
            if ($statement->optional && !isset($tables[$db][$name])) {
                return [$tables, $collations];
            }
            $source = $this->lookup($tables, [$db, $name]);
            if (!$statement->operations) {
                return [$tables, $collations];
            }
            $editor = new TableEditor($collations[$db] ?? $context->defaultCollation, $source);
            $tables[$db][$name] = $editor->build($statement->operations);
            // 同一 ALTER 只有最后一个改名目标生效，中间名称可以已被占用。
            $target = null;
            foreach ($statement->operations as $operation) {
                if ($operation->type === AlterOperationType::RENAME_TABLE) {
                    $target = $operation->subject;
                }
            }
            if ($target !== null) {
                $destination = $this->name($target);
                if ($destination !== [$db, $name]) {
                    $this->move($tables, [$db, $name], $destination);
                }
            }
        } elseif ($statement instanceof RenameTable) {
            foreach ($statement->pairs as [$from, $to]) {
                $this->move($tables, $this->name($from), $this->name($to));
            }
        } elseif ($statement instanceof DropTable) {
            foreach ($statement->tables as $table) {
                [$db, $name] = $this->name($table);
                if (!$statement->optional) {
                    $this->lookup($tables, [$db, $name]);
                }
                unset($tables[$db][$name]);
            }
        } elseif ($statement instanceof TruncateTable) {
            $this->lookup($tables, $this->name($statement->table));
        } elseif (!$statement instanceof SkippedStatement) {
            throw new SchemaException('不支持的结构变更：' . $statement::class);
        }
        return [$tables, $collations];
    }

    private function collation(CharsetOption $options, string $default): string
    {
        return Charset::collation($options->charset, $options->collation, $default);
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

    private function move(array &$tables, array $source, array $target): void
    {
        [$db, $name] = $source;
        [$toDb, $toName] = $target;
        if (isset($tables[$toDb][$toName])) {
            throw new SchemaException("目标表已经存在：{$toDb}.{$toName}");
        }
        $tables[$toDb][$toName] = $this->lookup($tables, $source);
        unset($tables[$db][$name]);
    }
}
