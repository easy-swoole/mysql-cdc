<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\MemberLiteral;
use EasySwoole\MysqlCdc\Schema\Statement\TypeDefinition;

final class TypeParser
{
    public static function parse(TokenStream $s): TypeDefinition
    {
        $offset = $s->sqlOffset();
        $name = strtolower($s->identifier());
        if ($name === 'long') {
            $name = $s->take('VARBINARY') ? 'mediumblob' : 'mediumtext';
            $s->take('VARCHAR');
        }
        $type = match ($name) {
            'serial' => 'bigint', 'middleint' => 'mediumint',
            'real' => $s->mode('REAL_AS_FLOAT') || $s->mode('ANSI') ? 'float' : 'double', 'float8' => 'double', 'float4' => 'float',
            'geometrycollection' => 'geomcollection',
            'nchar' => 'char', 'nvarchar' => 'varchar',
            'int1' => 'tinyint', 'int2' => 'smallint', 'int3' => 'mediumint',
            'int4', 'integer' => 'int', 'int8' => 'bigint',
            'bool', 'boolean' => 'tinyint', 'dec', 'numeric', 'fixed' => 'decimal',
            'character' => 'char', default => $name,
        };
        if ($type === 'double') {
            $s->take('PRECISION');
        } elseif ($type === 'char' && ($s->take('VARYING') || ($name === 'nchar' && $s->take('VARCHAR')))) {
            $type = 'varchar';
        }
        $members = $args = [];
        if ($s->peek() === '(') {
            $group = $s->group();
            do {
                if ($type === 'enum' || $type === 'set') {
                    $member = $group->read();
                    $members[] = match ($member->type) {
                        TokenType::STRING => new MemberLiteral($member->value, false),
                        TokenType::HEX => new MemberLiteral($member->value, true),
                        TokenType::BIT => MemberLiteral::fromBits($member->value),
                        default => throw new SchemaException('非法 ENUM 或 SET 成员', sqlOffset: $member->offset),
                    };
                } else {
                    $args[] = $group->uint(message: '非法类型参数：' . $group->peek());
                }
            } while ($group->take(','));
            $group->finish();
        }
        if (in_array($name, ['bool', 'boolean'], true)) {
            $args = [1];
        }
        $base = ColumnTypeEnum::tryFrom($type) ?? throw new SchemaException("不支持的字段类型或参数：{$name}", sqlOffset: $offset);
        $unsigned = $name === 'serial';
        $zerofill = false;
        while ($base->isNumeric() && $s->isWord('SIGNED', 'UNSIGNED', 'ZEROFILL')) {
            $modifier = strtoupper($s->next());
            $unsigned = $unsigned || $modifier === 'UNSIGNED';
            $zerofill = $zerofill || $modifier === 'ZEROFILL';
        }
        return new TypeDefinition($base, $args, $unsigned || $zerofill, $zerofill, $members);
    }
}
