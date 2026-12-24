<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;

/** CHANGE、RENAME 的 subject 描述目标，originalName 始终指向修改前的对象。 */
final class AlterOperation
{
    public function __construct(
        public readonly AlterOperationType $type,
        public readonly ColumnDefinition|IndexDefinition|ForeignKeyDefinition|TableName|CharsetOption|string $subject,
        public readonly ?string $originalName = null,
        public readonly bool $optional = false,
        public readonly ?bool $flag = null,
    ) {
    }
}
