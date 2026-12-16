<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Field;

/** MySQL TABLE_MAP 的列类型码。STRING 内嵌的 ENUM、SET 在读取元数据时展开。 */
enum FieldType: int
{
    case TINY = 1;
    case SHORT = 2;
    case LONG = 3;
    case FLOAT = 4;
    case DOUBLE = 5;
    case LONGLONG = 8;
    case INT24 = 9;
    case DATE = 10;
    case YEAR = 13;
    case VARCHAR = 15;
    case BIT = 16;
    case TIMESTAMP2 = 17;
    case DATETIME2 = 18;
    case TIME2 = 19;
    case JSON = 245;
    case NEWDECIMAL = 246;
    case ENUM = 247;
    case SET = 248;
    case BLOB = 252;
    case STRING = 254;
    case GEOMETRY = 255;

    public function hasSignedness(): bool
    {
        return match ($this) {
            self::TINY, self::SHORT, self::LONG, self::LONGLONG, self::INT24, self::YEAR,
            self::FLOAT, self::DOUBLE, self::NEWDECIMAL => true,
            default => false,
        };
    }
}
