<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use EasySwoole\MysqlCdc\Schema\SchemaRepository;

final class OrdersSchema
{
    public const ALTER = "ALTER TABLE orders ADD status ENUM('a,b','x''y') AFTER id,
        RENAME COLUMN name TO title, MODIFY tenant INT NOT NULL FIRST";

    public static function create(): SchemaRepository
    {
        $schema = new SchemaRepository();
        $schema->apply('shop', 'CREATE TABLE orders (id BIGINT UNSIGNED, tenant INT, name VARCHAR(20),
            PRIMARY KEY(tenant,id), KEY ix (name,id)) DEFAULT CHARSET=latin1');
        return $schema;
    }
}
