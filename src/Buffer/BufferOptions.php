<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Buffer;

use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\TransactionBufferException;

/** @internal 集合仅保留缓存参数，不引用连接及凭证。 */
final class BufferOptions
{
    public const DEFAULT_BYTES = 8 * 1024 * 1024;

    public function __construct(
        public readonly int $bytes = self::DEFAULT_BYTES,
        public readonly ?string $directory = null,
    ) {
    }

    public static function fromConfig(Config $config): self
    {
        return new self(bytes: $config->getTransactionBufferBytes(), directory: $config->getTempDir());
    }

    /** @return resource 在写入业务数据前解除目录项，最后一个句柄关闭时由系统释放。 */
    public function open()
    {
        $dir = $this->directory ?? sys_get_temp_dir();
        $path = $dir . DIRECTORY_SEPARATOR . 'cdc-' . bin2hex(random_bytes(16));
        $handle = @fopen($path, 'x+be');
        if ($handle === false) {
            throw new TransactionBufferException("无法在 {$dir} 创建事务临时文件");
        }
        if (!@unlink($path)) {
            fclose($handle);
            throw new TransactionBufferException("无法解除事务临时文件的目录项：{$path}");
        }
        return $handle;
    }
}
