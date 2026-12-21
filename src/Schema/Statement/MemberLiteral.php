<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Statement;

/** HEX 字面量在获取最终字符集后解码。 */
final class MemberLiteral
{
    public function __construct(
        public readonly string $value,
        public readonly bool $hexadecimal,
    ) {
    }

    /** 左侧补齐整字节。逐个半字节转换，保留前导零，不受 PHP 整数宽度影响。 */
    public static function fromBits(string $bits): self
    {
        $length = intdiv(strlen($bits) + 7, 8) * 8;
        $bits = str_pad($bits, $length, '0', STR_PAD_LEFT);
        $hex = '';
        for ($i = 0; $i < $length; $i += 4) {
            $hex .= dechex(bindec(substr($bits, $i, 4)));
        }
        return new self($hex, true);
    }
}
