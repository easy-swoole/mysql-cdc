<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use Generator;

/** 同一批输入分别检查错误发生的阶段和仓库失败后的状态。 */
final class RejectedDdl
{
    public static function lexicalErrors(): Generator
    {
        yield from self::cases([
            "ALTER TABLE orders ADD x ENUM('unfinished)" => 'DDL 引号未闭合',
            'ALTER TABLE orders ADD x INT /*!80000 INVISIBLE */' => '版本条件注释缺少源 MySQL 版本',
            'DROP TABLE orders; CREATE TABLE orders (id INT)' => '每次只能应用一条 DDL',
        ]);
    }

    public static function statementErrors(): Generator
    {
        yield from self::cases([
            'CREATE DATABASE bad ENGINE=InnoDB' => '不支持的数据库选项：ENGINE',
            'ALTER TABLE orders ADD bad INT AS (unknown_func(id)) UNSUPPORTED' => '不支持的属性：UNSUPPORTED',
            'ALTER TABLE orders ADD x INT REMOVE PARTITIONING BAD' => '不支持的 DDL 片段：BAD',
            'ALTER TABLE orders DROP PARTITION p1, ADD x INT' => '不支持的 DDL 片段：ADD',
            'ALTER TABLE orders DROP PARTITION p1, ALGORITHM=INPLACE' => '不支持的 DDL 片段：ALGORITHM',
            'ALTER TABLE orders COALESCE PARTITION 2, LOCK=NONE' => '不支持的 DDL 片段：LOCK',
            'ALTER TABLE orders ORDER BY id, ADD x INT' => '不支持的 DDL 片段：ADD',
            'ALTER TABLE orders ORDER BY id, ENGINE=InnoDB' => '不支持的 DDL 片段：ENGINE',
            'ALTER TABLE orders PARTITION BY HASH(id) PARTITIONS 2 BOGUS' => '不支持的 DDL 片段：BOGUS',
            'CREATE TABLE malformed (x INT) PARTITION BY RANGE(x) (PARTITION p0 VALUES LESS THAN (10)' => 'DDL 意外结束',
            'ALTER TABLE orders ADD x INT,' => '缺少 ALTER TABLE 子句',
            'ALTER TABLE orders ADD x DECIMAL(12, 2' => 'DDL 意外结束',
            'CREATE TABLE copy AS SELECT * FROM orders' => '查询建表缺少显式列定义',
            'UPDATE orders SET id = 1' => '不支持的 DDL：UPDATE',
        ]);
    }

    public static function columnAndIndexErrors(): Generator
    {
        yield from self::cases([
            'ALTER TABLE orders ADD extra INT, CHANGE extra x INT' => '字段不存在：extra',
            'ALTER TABLE orders ADD extra INT, DROP absent' => '字段不存在：absent',
            'ALTER TABLE orders CHANGE id number INT, ADD extra INT AFTER missing' => '字段不存在：missing',
            'ALTER TABLE orders ADD b INT, ADD b INT' => '字段名冲突：b',
            'ALTER TABLE orders ADD value INT GENERATED ALWAYS AS (id + 1) VIRTUAL, DROP missing' => '字段不存在：missing',
            'ALTER TABLE orders ADD value INT, ADD INDEX ix_missing (nonexistent)' => '字段不存在：nonexistent',
            'ALTER TABLE orders CHANGE id tenant BIGINT' => '字段名冲突：tenant',
            'ALTER TABLE orders ADD x INT, CONVERT TO CHARACTER SET unknown_charset' => '未知的默认排序规则：unknown_charset',
        ]);
    }

    public static function missingTables(): Generator
    {
        yield from self::cases([
            'RENAME TABLE orders TO moved, missing TO orders' => '表不存在：shop.missing',
            'DROP TABLE orders, missing' => '表不存在：shop.missing',
        ]);
    }

    private static function cases(array $errors): Generator
    {
        foreach ($errors as $ddl => $reason) {
            yield $ddl => [$ddl, $reason];
        }
    }
}
