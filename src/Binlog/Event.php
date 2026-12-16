<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

/** Binlog v4 公共事件头。raw 包含完整事件头、事件体以及源端附带的校验码。 */
final class Event
{
    public const QUERY = 2;
    public const ROTATE = 4;
    public const FORMAT_DESCRIPTION = 15;
    public const XID = 16;
    public const TABLE_MAP = 19;
    public const HEARTBEAT = 27;
    public const WRITE_ROWS = 30;
    public const UPDATE_ROWS = 31;
    public const DELETE_ROWS = 32;

    public readonly int $timestamp;
    public readonly int $type;
    public readonly int $serverId;
    public readonly int $nextPosition;
    public readonly int $flags;

    public function __construct(public readonly string $raw)
    {
        if (strlen($raw) < 19) {
            throw new \UnexpectedValueException('Binlog 事件头不完整');
        }
        $header = unpack('Vtimestamp/Ctype/VserverId/Vsize/VnextPosition/vflags', $raw);
        if ($header['size'] !== strlen($raw)) {
            throw new \UnexpectedValueException('Binlog 事件长度不匹配');
        }
        $this->timestamp = $header['timestamp'];
        $this->type = $header['type'];
        $this->serverId = $header['serverId'];
        $this->nextPosition = $header['nextPosition'];
        $this->flags = $header['flags'];
    }
}
