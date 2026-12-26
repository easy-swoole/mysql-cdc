<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;

/** @internal 只登记或移除视图名称，定义体不参与行解码。 */
final class ViewNames implements DdlStatementInterface
{
    /** @param list<TableName> $names */
    public function __construct(public readonly array $names, public readonly bool $drop = false)
    {
    }

    public function isSingleTable(): bool
    {
        return false;
    }
}
