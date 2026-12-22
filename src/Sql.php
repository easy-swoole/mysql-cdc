<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 预处理模板与已编码的参数，DDL 只保留日志原文。 */
final class Sql
{
    /** @internal @param list<int|float|string|null> $parameters @param list<int> $offsets */
    public function __construct(
        public readonly EventType $type,
        public readonly string $sql,
        public readonly array $parameters,
        private readonly array $offsets,
    ) {
    }

    public function toPlainText(): string
    {
        $text = '';
        $start = 0;
        foreach ($this->offsets as $i => $offset) {
            $value = $this->parameters[$i];
            $text .= substr($this->sql, $start, $offset - $start);
            $text .= match (true) {
                $value === null => 'NULL',
                is_int($value) => (string) $value,
                is_float($value) => self::floating($value),
                // ValueEncoder 只产生十六进制、十进制和时间格式的字符串。
                default => "'{$value}'",
            };
            $start = $offset + 1;
        }
        return $text . substr($this->sql, $start);
    }

    private static function floating(float $value): string
    {
        $number = sprintf('%.*h', -1, $value);
        return str_contains($number, 'e') ? $number : $number . 'e0';
    }
}
