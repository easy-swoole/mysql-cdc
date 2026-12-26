<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Exception;

/** @internal 结构采集将视图组不完整视为本次快照不可用。 */
final class ViewChangeException extends BinlogException
{
}
