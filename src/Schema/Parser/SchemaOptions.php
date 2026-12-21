<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\CharsetOption;
use EasySwoole\MysqlCdc\Schema\Statement\TableOptions;

/** @internal 库和表的选项作用域不同，只共享字符集与排序规则的计算。 */
final class SchemaOptions
{
    public static function startsDatabaseOption(TokenStream $s): bool
    {
        // ENCRYPTION 也可以是库名。省略库名时，选项后接等号或字符串值。
        if ($s->isWord('ENCRYPTION')) {
            $head = clone $s;
            $head->next();
            return $head->peek() === '=' || $head->token()?->type === TokenType::STRING;
        }
        return $s->isWord('DEFAULT', 'CHARACTER', 'CHAR', 'CHARSET', 'COLLATE') || $s->starts('READ', 'ONLY');
    }

    public static function database(TokenStream $s): CharsetOption
    {
        $charset = $collation = null;
        while ($s->peek() !== null) {
            $s->take('DEFAULT');
            $offset = $s->sqlOffset();
            $option = strtoupper($s->identifier());
            if ($option === 'READ') {
                $s->expect('ONLY');
            } elseif ($option === 'CHARACTER' || $option === 'CHAR') {
                $s->expect('SET');
                $option = 'CHARSET';
            }
            $s->take('=');
            switch ($option) {
                case 'CHARSET': $charset = $s->value(); break;
                case 'COLLATE': $collation = $s->value(); break;
                case 'READ': case 'ENCRYPTION': $s->value(); break;
                default: throw new SchemaException("不支持的数据库选项：{$option}", sqlOffset: $offset);
            }
        }
        return new CharsetOption($charset, $collation);
    }

    public static function table(TokenStream $s, bool $create = false): TableOptions
    {
        $charset = $collation = $engine = null;
        while ($s->peek() !== null && ($create || $s->peek() !== ',')) {
            if ($create && $s->take(',') && $s->peek() === null) {
                throw $s->error('缺少表选项');
            }
            if ($create && $s->starts('PARTITION', 'BY')) {
                break;
            }
            $s->take('DEFAULT');
            $offset = $s->sqlOffset();
            $option = strtoupper($s->identifier());
            if ($option === 'CHARACTER' || $option === 'CHAR') {
                $s->expect('SET');
                $option = 'CHARSET';
            }
            $s->take('=');
            switch ($option) {
                case 'CHARSET': $charset = $s->value(); break;
                case 'COLLATE': $collation = $s->value(); break;
                case 'DATA':
                case 'INDEX':
                    $s->expect('DIRECTORY');
                    $s->take('=');
                    $s->value();
                    break;
                case 'UNION':
                    $s->skipGroup();
                    break;
                case 'ENABLE':
                case 'DISABLE':
                    $s->expect('KEYS');
                    break;
                case 'START':
                    if (!$create) {
                        throw new SchemaException('START TRANSACTION 只用于建表日志', sqlOffset: $offset);
                    }
                    // ROW 模式下 CREATE TABLE ... SELECT 的 Query 事件。
                    $s->expect('TRANSACTION');
                    break;
                case 'FORCE':
                    break;
                case 'SECONDARY_LOAD':
                case 'SECONDARY_UNLOAD':
                    if ($s->take('PARTITION')) {
                        $s->skipGroup();
                    }
                    if ($s->take('GUIDED')) {
                        $s->value();
                    }
                    break;
                case 'ENGINE':
                    $engine = strtoupper($s->value());
                    break;
                case 'COMMENT': case 'ROW_FORMAT': case 'AUTO_INCREMENT':
                case 'ALGORITHM': case 'LOCK': case 'STORAGE': case 'TABLESPACE':
                case 'STATS_PERSISTENT': case 'STATS_AUTO_RECALC': case 'STATS_SAMPLE_PAGES':
                case 'AVG_ROW_LENGTH': case 'CHECKSUM': case 'COMPRESSION': case 'ENCRYPTION':
                case 'SECONDARY_ENGINE': case 'SECONDARY_ENGINE_ATTRIBUTE': case 'ENGINE_ATTRIBUTE':
                case 'INSERT_METHOD': case 'KEY_BLOCK_SIZE': case 'MAX_ROWS': case 'MIN_ROWS':
                case 'PACK_KEYS': case 'DELAY_KEY_WRITE': case 'CONNECTION': case 'PASSWORD':
                case 'AUTOEXTEND_SIZE': case 'BLOCK_FORMAT': case 'AUTO_REFRESH_SOURCE':
                    $s->value();
                    break;
                default: throw new SchemaException("不支持的表选项：{$option}", sqlOffset: $offset);
            }
        }
        return new TableOptions($charset, $collation, $engine);
    }
}
