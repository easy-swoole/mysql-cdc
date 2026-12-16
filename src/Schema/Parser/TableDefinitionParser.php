<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\Statement\AlterOperation;

/** @internal CREATE 和 ADD 共用列、约束、索引声明。 */
final class TableDefinitionParser
{
    /** @return list<AlterOperation> */
    public static function definitions(TokenStream $s): array
    {
        $result = [];
        do {
            array_push($result, ...self::definition($s));
        } while ($s->take(','));
        $s->finish();
        return $result;
    }

    /** @return list<AlterOperation> */
    public static function definition(TokenStream $s): array
    {
        $column = $s->take('COLUMN');
        if ($s->peek() === '(') {
            return self::definitions($s->group());
        }
        if (!$column && in_array(strtoupper($s->peek() ?? ''), [
            'PRIMARY', 'UNIQUE', 'KEY', 'INDEX', 'CHECK', 'FOREIGN', 'CONSTRAINT', 'FULLTEXT', 'SPATIAL',
        ], true)) {
            $index = IndexParser::definition($s);
            return $index === null ? [] : [$index];
        }
        $optional = $column && $s->ifExists(true);
        return [new AlterOperation(AlterOperationType::ADD_COLUMN, ColumnParser::parse($s), optional: $optional)];
    }
}
