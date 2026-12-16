<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum;

/** 字面量保留声明时的值，成员的顺序决定 ENUM 和 SET 的含义。 */
final class TypeDefinition
{
    /**
     * @param list<int> $arguments
     * @param list<MemberLiteral> $members
     */
    public function __construct(
        public readonly ColumnTypeEnum $base,
        public readonly array $arguments,
        public readonly bool $unsigned,
        public readonly bool $zerofill,
        public readonly array $members,
    ) {
    }
}
