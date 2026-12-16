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
            self::CHAR, self::VARCHAR, self::ENUM, self::SET => true,
            default => $this->isText(),
        };
    }

    public function isInteger(): bool
    {
        return in_array($this, [self::TINYINT, self::SMALLINT, self::MEDIUMINT, self::INT, self::BIGINT], true);
    }

    public function isNumeric(): bool
    {
        return $this->isInteger() || $this === self::DECIMAL || $this->isFloatingPoint();
    }

    public function isFloatingPoint(): bool
    {
        return $this === self::FLOAT || $this === self::DOUBLE;
    }

    public function isTemporal(): bool
    {
        return $this === self::DATE || $this === self::YEAR || $this->hasFractionalSeconds();
    }

    public function isStringWithLength(): bool
    {
        return in_array($this, [self::CHAR, self::VARCHAR, self::BINARY, self::VARBINARY], true);
    }

    public function isBinary(): bool
    {
        return $this === self::BINARY || $this === self::VARBINARY || $this->isBlob();
    }

    public function isText(): bool
    {
        return in_array($this, [self::TINYTEXT, self::TEXT, self::MEDIUMTEXT, self::LONGTEXT], true);
    }

    public function isBlob(): bool
    {
        return in_array($this, [self::TINYBLOB, self::BLOB, self::MEDIUMBLOB, self::LONGBLOB], true);
    }

    public function isBlobOrText(): bool
    {
        return $this->isBlob() || $this->isText();
    }

    public function isSpatial(): bool
    {
        return match ($this) {
            self::GEOMETRY, self::POINT, self::LINESTRING, self::POLYGON,
            self::MULTIPOINT, self::MULTILINESTRING, self::MULTIPOLYGON, self::GEOMCOLLECTION => true,
            default => false,
        };
    }

    public function hasFractionalSeconds(): bool
    {
        return in_array($this, [self::TIME, self::DATETIME, self::TIMESTAMP], true);
    }
}
