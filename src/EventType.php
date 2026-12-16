<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 订阅回调中的业务操作。底层复制协议类型见 Binlog\EventType。 */
enum EventType: string
{
    case INSERT = 'INSERT';
    case UPDATE = 'UPDATE';
    case DELETE = 'DELETE';
    case DDL = 'DDL';
}
