<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Exception;

/** 事件不完整、校验失败或不支持当前编码时停止解码。 */
final class BinlogException extends \UnexpectedValueException
{
}
