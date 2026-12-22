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

    private ?string $work = null;

    public function __construct(private readonly string $path)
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
        // 只清理本订阅锁记下的随机文件名。进程被强杀时，锁内容留给下次持锁者。
        $suffix = fread($handle, 64);
        if (is_string($suffix) && preg_match('/^\.seek\.[a-f0-9]{32}$/D', $suffix)) {
            $this->work = $path . $suffix;
            $this->cleanup();
        }
    }

    public function createWorkFile(): string
    {
        if ($this->work !== null) {
            throw new CheckpointException(CheckpointError::STORAGE_ERROR, '上一次跳转工作文件尚未清理，不能覆盖登记');
        }
        $suffix = '.seek.' . bin2hex(random_bytes(16));
        rewind($this->handle);
        if (!ftruncate($this->handle, 0) || fwrite($this->handle, $suffix) !== strlen($suffix) || !fflush($this->handle)) {
            throw new CheckpointException(CheckpointError::STORAGE_ERROR, '无法登记跳转工作文件');
        }
        $name = $this->path . $suffix;
        $file = @fopen($name, 'x');
        if ($file === false) {
            ftruncate($this->handle, 0);
            throw new CheckpointException(CheckpointError::STORAGE_ERROR, '无法创建跳转工作文件');
        }
        fclose($file);
        return $this->work = $name;
    }

    private function cleanup(): void
    {
        if ($this->work === null) {
            return;
        }
        foreach (['-wal', '-shm', '-journal', ''] as $suffix) {
            $path = $this->work . $suffix;
            if ((file_exists($path) || is_link($path)) && !@unlink($path)) {
                return;
            }
        }
        if (@ftruncate($this->handle, 0)) {
            $this->work = null;
        }
    }

    public function release(): void
    {
        // 发布可能已经提交，未清理的登记留给下一持锁者，不改变已提交的结果。
        try {
            $this->cleanup();
        } finally {
            fclose($this->handle);
        }
    }
}
