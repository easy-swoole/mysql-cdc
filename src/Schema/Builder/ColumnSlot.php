<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\Column;

/** @internal 单条语句内的列身份。删除后仍保留原列供索引重建。 */
final class ColumnSlot
{
    public bool $dropped = false;

    public function __construct(
        public readonly ?Column $original,
        public Column $column,
    ) {
    }
}
