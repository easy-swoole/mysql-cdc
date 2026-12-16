<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Storage;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;

/** @internal 每次操作独立打开文件。只关闭句柄，不删除锁文件，避免其他进程锁住不同的文件。 */
final class SubscriptionLock
{
    private $handle;

    public function __construct(string $path)
    {
        $file = $path . '.lock';
        $handle = @fopen($file, 'c+e');
        if ($handle === false) {
            throw new CheckpointException(CheckpointError::STORAGE_ERROR, "无法打开订阅锁文件：{$file}");
        }
        if (!flock($handle, LOCK_EX | LOCK_NB, $blocked)) {
            fclose($handle);
            if ($blocked) {
                throw new SubscriptionLockedException("订阅已被占用：{$path}");
            }
            throw new CheckpointException(CheckpointError::STORAGE_ERROR, "无法锁定订阅：{$path}");
        }
        $this->handle = $handle;
    }

    public function release(): void
    {
        fclose($this->handle);
    }
}
