<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\Collation;
use EasySwoole\MysqlCdc\Schema\DdlDefaults;
use EasySwoole\MysqlCdc\Schema\SchemaException;

/** @internal MySQL 8 默认排序规则、字符宽度及枚举成员的编码转换。 */
final class Charset
{
    private const DEFAULTS = [
        'armscii8' => ['armscii8_general_ci', 1],
        'ascii' => ['ascii_general_ci', 1],
        'big5' => ['big5_chinese_ci', 2],
        'binary' => ['binary', 1],
        'cp1250' => ['cp1250_general_ci', 1],
        'cp1251' => ['cp1251_general_ci', 1],
        'cp1256' => ['cp1256_general_ci', 1],
        'cp1257' => ['cp1257_general_ci', 1],
        'cp850' => ['cp850_general_ci', 1],
        'cp852' => ['cp852_general_ci', 1],
        'cp866' => ['cp866_general_ci', 1],
        'cp932' => ['cp932_japanese_ci', 2],
        'dec8' => ['dec8_swedish_ci', 1],
        'eucjpms' => ['eucjpms_japanese_ci', 3],
        'euckr' => ['euckr_korean_ci', 2],
        'gb18030' => ['gb18030_chinese_ci', 4],
        'gb2312' => ['gb2312_chinese_ci', 2],
        'gbk' => ['gbk_chinese_ci', 2],
        'geostd8' => ['geostd8_general_ci', 1],
        'greek' => ['greek_general_ci', 1],
        'hebrew' => ['hebrew_general_ci', 1],
        'hp8' => ['hp8_english_ci', 1],
        'keybcs2' => ['keybcs2_general_ci', 1],
        'koi8r' => ['koi8r_general_ci', 1],
        'koi8u' => ['koi8u_general_ci', 1],
        'latin1' => ['latin1_swedish_ci', 1],
        'latin2' => ['latin2_general_ci', 1],
        'latin5' => ['latin5_turkish_ci', 1],
        'latin7' => ['latin7_general_ci', 1],
        'macce' => ['macce_general_ci', 1],
        'macroman' => ['macroman_general_ci', 1],
        'sjis' => ['sjis_japanese_ci', 2],
        'swe7' => ['swe7_swedish_ci', 1],
        'tis620' => ['tis620_thai_ci', 1],
        'ucs2' => ['ucs2_general_ci', 2],
        'ujis' => ['ujis_japanese_ci', 3],
        'utf16' => ['utf16_general_ci', 4],
        'utf16le' => ['utf16le_general_ci', 4],
        'utf32' => ['utf32_general_ci', 4],
        'utf8mb3' => ['utf8mb3_general_ci', 3],
        'utf8mb4' => ['utf8mb4_0900_ai_ci', 4],
    ];

    /** 十六进制 DDL 字面量和 FULL 中的成员使用相同的源编码，无法转换时返回 null。 */
    public static function decodeMember(?string $charset, string $bytes): ?string
    {
        $encoding = self::memberEncoding($charset);
        if ($encoding === null || !function_exists('iconv')) {
            return null;
        }
        $decoded = @iconv($encoding, 'UTF-8', $bytes);
        return $decoded === false ? null : $decoded;
    }

    /** CONVERT TO binary 保留原列字节，不能直接使用内存中的 UTF-8 文本。 */
    public static function encodeMember(string $charset, string $text): ?string
    {
        if (self::isUtf8($charset)) {
            return $text;
        }
        // 某些多字节编码的不同字节序列可能解出同一文本，反向编码无法确定原值。
        if (self::width($charset) > 1 && !in_array($charset, ['ucs2', 'utf16', 'utf16le', 'utf32'], true)) {
            return null;
        }
        $encoding = self::memberEncoding($charset);
        if ($encoding === null || !function_exists('iconv')) {
            return null;
        }
        $bytes = @iconv('UTF-8', $encoding, $text);
        return $bytes !== false && self::decodeMember($charset, $bytes) === $text ? $bytes : null;
    }

    /** 显式指定编码和字节序，供 DDL、字典和 FULL 成员共用。 */
    private static function memberEncoding(?string $charset): ?string
    {
        return match ($charset) {
            'utf16' => 'UTF-16BE', 'utf16le' => 'UTF-16LE', 'utf32' => 'UTF-32BE', 'ucs2' => 'UCS-2BE',
            'ujis' => 'EUC-JP', 'koi8r' => 'KOI8-R', 'koi8u' => 'KOI8-U',
            'ascii' => 'ASCII', 'latin1' => 'Windows-1252', 'latin2' => 'ISO-8859-2', 'latin5' => 'ISO-8859-9',
            'latin7' => 'ISO-8859-13', 'greek' => 'ISO-8859-7', 'hebrew' => 'ISO-8859-8',
            'euckr' => 'EUC-KR', 'sjis' => 'SHIFT_JIS', 'tis620' => 'TIS-620',
            'big5', 'cp1250', 'cp1251', 'cp1256', 'cp1257', 'cp850', 'cp852', 'cp866', 'cp932',
            'eucjpms', 'gb18030', 'gb2312', 'gbk', 'macroman' => $charset,
            default => null,
        };
    }

    private static function normalize(string $charset): string
    {
        return $charset === 'utf8' ? 'utf8mb3' : $charset;
    }

    public static function isUtf8(?string $charset): bool
    {
        return in_array($charset, ['utf8', 'utf8mb3', 'utf8mb4'], true);
    }

    public static function fromCollation(string $collation): string
    {
        return self::normalize(explode('_', $collation, 2)[0]);
    }

    public static function width(string $charset): int
    {
        $charset = self::normalize($charset);
        return self::DEFAULTS[$charset][1] ?? throw new SchemaException("未知的字符集宽度：{$charset}");
    }

    public static function collation(
        ?string $charset, ?string $collation, int|string $default, DdlDefaults $defaults,
    ): string {
        $charset = $charset === null ? null : self::normalize(strtolower($charset));
        if ($collation !== null) {
            $collation = preg_replace('/^utf8_/', 'utf8mb3_', strtolower($collation));
            if (($collation !== 'binary' && !str_contains($collation, '_')) || ($charset !== null && self::fromCollation($collation) !== $charset)) {
                throw new SchemaException("字符集与排序规则不匹配：{$collation}");
            }
            return $collation;
        }
        if ($charset === null) {
            return Collation::name($default);
        }
        if ($charset === 'utf8mb4') {
            $name = Collation::name($defaults->utf8mb4Collation);
            if (self::fromCollation($name) !== 'utf8mb4') {
                throw new SchemaException("utf8mb4 默认排序规则无效：{$name}");
            }
            return $name;
        }
        return self::DEFAULTS[$charset][0] ?? throw new SchemaException("未知的默认排序规则：{$charset}");
    }
}
