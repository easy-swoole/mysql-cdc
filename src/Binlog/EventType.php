<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

/** MySQL binlog v4 类型码。未定义的类型保留在 Event::$typeCode。 */
enum EventType: int
{
    case UNKNOWN = 0;
    case QUERY = 2;
    case STOP = 3;
    case ROTATE = 4;
    case INTVAR = 5;
    case RAND = 13;
    case USER_VAR = 14;
    case FORMAT_DESCRIPTION = 15;
    case XID = 16;
    case BEGIN_LOAD_QUERY = 17;
    case EXECUTE_LOAD_QUERY = 18;
    case TABLE_MAP = 19;
    case WRITE_ROWS_V1 = 23;
    case UPDATE_ROWS_V1 = 24;
    case DELETE_ROWS_V1 = 25;
    case INCIDENT = 26;
    case HEARTBEAT = 27;
    case IGNORABLE = 28;
    case ROWS_QUERY = 29;
    case WRITE_ROWS = 30;
    case UPDATE_ROWS = 31;
    case DELETE_ROWS = 32;
    case GTID = 33;
    case ANONYMOUS_GTID = 34;
    case PREVIOUS_GTIDS = 35;
    case TRANSACTION_CONTEXT = 36;
    case VIEW_CHANGE = 37;
    case XA_PREPARE = 38;
    case PARTIAL_UPDATE_ROWS = 39;
    case TRANSACTION_PAYLOAD = 40;
    case HEARTBEAT_V2 = 41;
    case GTID_TAGGED = 42;

    public function isRows(): bool
    {
        return $this === self::WRITE_ROWS || $this === self::DELETE_ROWS || $this->isUpdateRows();
    }

    public function isUpdateRows(): bool
    {
        return $this === self::UPDATE_ROWS || $this === self::PARTIAL_UPDATE_ROWS;
    }

    public function isNamedGtid(): bool
    {
        return $this === self::GTID || $this === self::GTID_TAGGED;
    }

    public function isGroupHeader(): bool
    {
        return $this === self::ANONYMOUS_GTID || $this->isNamedGtid();
    }

    public function isHeartbeat(): bool
    {
        return $this === self::HEARTBEAT || $this === self::HEARTBEAT_V2;
    }
}
