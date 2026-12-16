<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Schema\Table;

/** 单行及其 TABLE_MAP 当时的不可变表结构。未出现在镜像中的列不补值。 */
final class NamedRow
{
    public function __construct(
        public readonly string $database,
        public readonly string $table,
        public readonly Table $schema,
        public readonly Event $event,
        public readonly ?array $before,
        public readonly ?array $after,
    ) {
    }
}
