<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Enum;

enum ColumnTypeEnum: string
{
    case TINYINT = 'tinyint';
    case SMALLINT = 'smallint';
    case MEDIUMINT = 'mediumint';
    case INT = 'int';
    case BIGINT = 'bigint';
    case DECIMAL = 'decimal';
    case FLOAT = 'float';
    case DOUBLE = 'double';
    case DATE = 'date';
    case DATETIME = 'datetime';
    case TIME = 'time';
    case TIMESTAMP = 'timestamp';
    case YEAR = 'year';
    case CHAR = 'char';
    case VARCHAR = 'varchar';
    case BINARY = 'binary';
    case VARBINARY = 'varbinary';
    case TINYTEXT = 'tinytext';
    case TEXT = 'text';
    case MEDIUMTEXT = 'mediumtext';
    case LONGTEXT = 'longtext';
    case TINYBLOB = 'tinyblob';
    case BLOB = 'blob';
    case MEDIUMBLOB = 'mediumblob';
    case LONGBLOB = 'longblob';
    case BIT = 'bit';
    case ENUM = 'enum';
    case SET = 'set';
    case JSON = 'json';
    case GEOMETRY = 'geometry';
    case POINT = 'point';
    case LINESTRING = 'linestring';
    case POLYGON = 'polygon';
    case MULTIPOINT = 'multipoint';
    case MULTILINESTRING = 'multilinestring';
    case MULTIPOLYGON = 'multipolygon';
    case GEOMCOLLECTION = 'geomcollection';

    public function isCharacter(): bool
    {
        return match ($this) {
            self::CHAR, self::VARCHAR, self::TINYTEXT, self::TEXT, self::MEDIUMTEXT, self::LONGTEXT,
            self::ENUM, self::SET => true,
            default => false,
        };
    }

    public function isInteger(): bool
    {
        return in_array($this, [self::TINYINT, self::SMALLINT, self::MEDIUMINT, self::INT, self::BIGINT], true);
    }

    public function isNumeric(): bool
    {
        return $this->isInteger() || in_array($this, [self::DECIMAL, self::FLOAT, self::DOUBLE], true);
    }

    public function hasFractionalSeconds(): bool
    {
        return in_array($this, [self::TIME, self::DATETIME, self::TIMESTAMP], true);
    }
}
