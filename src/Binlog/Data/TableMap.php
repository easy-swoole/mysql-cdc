<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\AbstractInterface\EventDataInterface;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;

final class TableMap implements EventDataInterface
{
    private function __construct(
        public readonly int $tableId,
        public readonly int $flags,
        public readonly string $database,
        public readonly string $table,
        public readonly int $columnCount,
        /** 每列一个类型字节，其余元数据留给列值解码阶段。 */
        public readonly string $columnTypes,
        public readonly string $metadata,
        public readonly string $nullableBitmap,
        public readonly string $optionalMetadata,
    ) {
    }

    public static function decode(Reader $body): self
    {
        $id = $body->uint48();
        $flags = $body->uint16();
        $database = $body->terminated($body->uint8());
        $table = $body->terminated($body->uint8());
        $count = $body->length();
        if (!$count || $database === '' || $table === '') {
            throw new BinlogException('TABLE_MAP 库表名或列数无效');
        }
        $types = $body->take($count);
        $metadata = $body->take($body->length());
        $nullable = $body->take(intdiv($count + 7, 8));
        return new self($id, $flags, $database, $table, $count, $types, $metadata, $nullable, $body->rest());
    }
}
