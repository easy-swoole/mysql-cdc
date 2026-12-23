<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\AbstractInterface;

/** 一次解析的结果可以在不同的内存结构上重复应用。 */
interface DdlStatementInterface
{
    /** 按原始语句判断，不能用订阅过滤后的变更数量反推。 */
    public function isSingleTable(): bool;
}
