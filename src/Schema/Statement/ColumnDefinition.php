<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\Schema\ColumnAttributes;

/** 保留未指定的属性，建表或修改表时再确定默认值。 */
final class ColumnDefinition
{
    public function __construct(
        public readonly string $name,
        public readonly TypeDefinition $type,
        public readonly ?bool $nullable,
        public readonly ?string $charset,
        public readonly ?string $collation,
        public readonly bool $binary,
        public readonly bool $primary,
        public readonly bool $unique,
        public readonly ColumnAttributes $attributes,
        public readonly bool $first = false,
        public readonly ?string $after = null,
        public readonly bool $hasExplicitDefault = false,
    ) {
    }
}
