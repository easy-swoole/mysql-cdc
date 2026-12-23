<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

enum CheckpointError
{
    case NOT_FOUND;
    case SERVER_CHANGED;
    case GTID_MODE_CHANGED;
    case GTID_MISSING;
    case DATABASE_CHANGED;
    case CASE_MODE_CHANGED;
    case BINLOG_PURGED;
    case INVALID_POSITION;
    case HISTORY_MISMATCH;
    case INVALID_SCHEMA;
    case XA_NOT_FOUND;
    case XA_ALREADY_EXISTS;
    case INVALID_XA;
    case STORAGE_ERROR;
}
