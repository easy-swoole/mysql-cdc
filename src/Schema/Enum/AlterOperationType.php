<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Enum;

enum AlterOperationType
{
    case ADD_COLUMN;
    case CHANGE_COLUMN;
    case MODIFY_COLUMN;
    case DROP_COLUMN;
    case RENAME_COLUMN;
    case SET_INVISIBLE;
    case SET_DEFAULT;
    case ADD_INDEX;
    case DROP_INDEX;
    case RENAME_INDEX;
    case ADD_FOREIGN_KEY;
    case DROP_CONSTRAINT;
    case RENAME_TABLE;
    case TABLE_OPTIONS;
    case CONVERT_CHARSET;
}
