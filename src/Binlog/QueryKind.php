<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

/** @internal 不产生订阅库 DDL 事件的 QUERY。无法判断语义的语句在解析阶段停止。 */
enum QueryKind
{
    case BEGIN;
    case COMMIT;
    case ROLLBACK;
    case SAVEPOINT;
    case MAINTENANCE;
    /** 只更新历史名称，组尾仍需确认结构。 */
    case VIEW_NAMES;
    case FILTERED;
    case IGNORED;
}
