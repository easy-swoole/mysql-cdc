<?php

declare(strict_types=1);

// 只在独立测试进程加载。用 Fiber 精确模拟文件 Hook 让出执行权，实际读写仍由 PHP 完成。
namespace EasySwoole\MysqlCdc\Storage;

function fopen(string $path, string $mode)
{
    if (\Fiber::getCurrent() && str_ends_with($path, '.lock')) {
        \Fiber::suspend('lock');
    }
    return \fopen($path, $mode);
}

namespace EasySwoole\MysqlCdc\Buffer;

function fwrite($handle, string $data): int|false
{
    if (\Fiber::getCurrent() && ftell($handle) === 0) {
        \Fiber::suspend('spill');
    }
    return \fwrite($handle, $data);
}
