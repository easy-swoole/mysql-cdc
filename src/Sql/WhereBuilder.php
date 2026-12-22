<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Sql;

use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\Exception\SqlGenerationException;
use EasySwoole\MysqlCdc\Schema\Column;
use EasySwoole\MysqlCdc\Schema\IdentifierCase;

/** @internal 只从执行前镜像选择完整的唯一键。 */
final class WhereBuilder
{
    /** @return list<Column> */
    public static function locator(Event $event): array
    {
        $table = $event->getSchema();
        $before = $event->getBefore();
        $columns = [];
        foreach ($table->columns() as $column) {
            $columns[IdentifierCase::lower($column->name)] = $column;
        }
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
                $column = $columns[IdentifierCase::lower($field)];
                if ($column->nullable || !$column->isWritable() || !isset($before[$column->name])) {
                    continue 2;
                }
                $key[] = $column;
            }
            if ($key) {
                return $key;
            }
        }
        throw new SqlGenerationException('NO_LOCATOR', $event);
    }
}
