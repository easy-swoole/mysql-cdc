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
                    if ($member->type !== TokenType::HEX && $member->type !== TokenType::STRING) {
                        throw new SchemaException('非法 ENUM 或 SET 成员');
                    }
                    $members[] = new MemberLiteral($member->value, $member->type === TokenType::HEX);
                } else {
                    $n = $group->next();
                    if (!preg_match('/^[0-9]+$/D', $n)) {
                        throw new SchemaException("非法类型参数：{$n}");
                    }
                    $args[] = (int) $n;
                }
            } while ($group->take(','));
            $group->finish();
        }
        if (in_array($name, ['bool', 'boolean'], true)) {
            $args = [1];
        }
        $base = ColumnTypeEnum::tryFrom($type) ?? throw new SchemaException("不支持的字段类型或参数：{$name}");
        $unsigned = $name === 'serial';
        $zerofill = false;
        while ($base->isNumeric() && in_array(strtoupper($s->peek() ?? ''), ['SIGNED','UNSIGNED','ZEROFILL'], true)) {
            $modifier = strtoupper($s->next());
            $unsigned = $unsigned || $modifier === 'UNSIGNED';
            $zerofill = $zerofill || $modifier === 'ZEROFILL';
        }
        return new TypeDefinition($base, $args, $unsigned || $zerofill, $zerofill, $members);
    }
}
