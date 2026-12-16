<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Exception;

use EasySwoole\MysqlCdc\CheckpointError;

final class CheckpointException extends \RuntimeException
{
    public function __construct(
        public readonly CheckpointError $reason,
        string $message,
        ?\Throwable $previous = null,
    ) {
        parent::__construct($message, 0, $previous);
    }
}
