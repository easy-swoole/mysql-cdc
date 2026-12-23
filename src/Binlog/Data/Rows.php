<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\AbstractInterface\EventDataInterface;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;

final class Rows implements EventDataInterface
{
    private function __construct(
        public readonly int $tableId,
        public readonly int $flags,
        public readonly string $extraData,
        public readonly int $columnCount,
        /** 写入或删除的列位图，UPDATE 时为修改前的位图。 */
        public readonly string $columnsBitmap,
        public readonly ?string $afterBitmap,
        /** 从第一行的空值位图开始，不包含 CRC32。 */
        public readonly string $rowBytes,
    ) {
    }

    public function endsStatement(): bool
    {
        return ($this->flags & 1) !== 0; // STMT_END_F
    }

    public static function decode(Reader $body, bool $update): self
    {
        $id = $body->uint48();
        $flags = $body->uint16();
        $extraLength = $body->uint16();
        if ($extraLength < 2) {
            throw new BinlogException('行事件额外头长度无效');
        }
        $extra = $body->take($extraLength - 2);
        $count = $body->length();
        $width = intdiv($count + 7, 8);
        $columns = $body->take($width);
        $after = $update ? $body->take($width) : null;
        if (!$count || !$body->remaining()) {
            throw new BinlogException('行事件缺少列或行数据');
        }
        return new self($id, $flags, $extra, $count, $columns, $after, $body->rest());
    }
}
