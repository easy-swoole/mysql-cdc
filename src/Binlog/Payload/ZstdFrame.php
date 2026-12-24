<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Payload;

use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use Generator;

/** @internal 扩展不返回帧结束状态。按 RFC 8878 的块界限喂入，检查截断和尾随数据。 */
final class ZstdFrame
{
    public static function available(): bool
    {
        return function_exists('zstd_uncompress_init') && function_exists('zstd_uncompress_add');
    }

    /** @return Generator<int,string> 每块最多产生 128 KiB，避免高压缩率下一次展开整笔事务。 */
    public static function blocks(Reader $input, int $length): Generator
    {
        if (!self::available()) {
            throw new BinlogException('压缩事务需要支持增量解压的 ext-zstd');
        }
        $end = $input->position() + $length;
        $header = $input->take(5);
        $flags = ord($header[4]);
        if (substr($header, 0, 4) !== "\x28\xb5\x2f\xfd" || ($flags & 8)) {
            throw new BinlogException('ZSTD 帧头无效');
        }
        $single = ($flags & 32) !== 0;
        $size = [$single ? 1 : 0, 2, 4, 8][$flags >> 6];
        $header .= $input->take(($single ? 0 : 1) + [0, 1, 2, 4][$flags & 3] + $size);
        $ctx = zstd_uncompress_init();
        if (!$ctx) {
            throw new BinlogException('无法创建 ZSTD 解压上下文');
        }
        do {
            $block = $input->take(3);
            $bits = unpack('V', $block . "\0")[1];
            $last = (bool) ($bits & 1);
            $type = ($bits >> 1) & 3;
            $size = $bits >> 3;
            if ($type === 3 || $size > 131072) {
                throw new BinlogException('ZSTD 块头无效');
            }
            $bytes = $input->take($type === 1 ? 1 : $size);
            if ($last && ($flags & 4)) {
                $bytes .= $input->take(4);
            }
            if ($input->position() > $end || ($last && $input->position() !== $end)) {
                throw new BinlogException('ZSTD 帧与载荷长度不匹配');
            }
            $plain = @zstd_uncompress_add($ctx, $header . $block . $bytes);
            if ($plain === false) {
                throw new BinlogException('ZSTD 块解压失败');
            }
            yield $plain;
            $header = '';
        } while (!$last);
    }
}
