<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Builder;

use EasySwoole\MysqlCdc\Schema\SchemaException;

/** @internal MySQL 8 默认排序规则及每字符最大字节数，用于推导 TEXT 长度。 */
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

    public static function width(string $charset): int
    {
        return self::DEFAULTS[$charset][1] ?? throw new SchemaException("未知的字符集宽度：{$charset}");
    }

    public static function collation(?string $charset, ?string $collation, string $default): string
    {
        $charset = $charset === null ? null : strtolower($charset);
        if ($charset === 'utf8') {
            $charset = 'utf8mb3';
        }
        if ($collation !== null) {
            $collation = preg_replace('/^utf8_/', 'utf8mb3_', strtolower($collation));
            if (($collation !== 'binary' && !str_contains($collation, '_')) || ($charset !== null && explode('_', $collation, 2)[0] !== $charset)) {
                throw new SchemaException("字符集与排序规则不匹配：{$collation}");
            }
            return $collation;
        }
        if ($charset === null) {
            return $default;
        }
        return self::DEFAULTS[$charset][0] ?? throw new SchemaException("未知的默认排序规则：{$charset}");
    }
}
