<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Exception;

/** 临时缓存失效，本次会话不得确认该事务。 */
final class TransactionBufferException extends \RuntimeException
{
}
