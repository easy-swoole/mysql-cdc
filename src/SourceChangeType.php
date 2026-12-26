<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

enum SourceChangeType
{
    /** 常驻复制流已从另一节点收到有效响应。 */
    case ACTIVE;

    /** 另一节点的进度已成功写入断点。 */
    case DURABLE;
}
