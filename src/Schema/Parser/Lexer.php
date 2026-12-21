<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\SchemaException;

/** @internal 每次扫描只使用本条 SQL 的模式与源版本。 */
final class Lexer
{
    private int $offset = 0;
    private bool $skipped = false;
    private readonly array $modes;
    private readonly bool $ansi;

    private function __construct(private readonly string $sql, private readonly ?int $version, string $sqlMode)
    {
        $this->modes = array_fill_keys(array_map('trim', explode(',', strtoupper($sqlMode))), true);
        $this->ansi = isset($this->modes['ANSI_QUOTES']) || isset($this->modes['ANSI']);
    }

    public static function scan(
        string $sql, ?int $version = null, string $sqlMode = '', bool $allowCompound = false,
    ): TokenStream {
        $lexer = new self($sql, $version, $sqlMode);
        $tokens = $lexer->tokens();
        $endOffset = strlen($sql);
        if ($tokens && end($tokens)->raw === ';') {
            $endOffset = array_pop($tokens)->offset;
        }
        foreach ($tokens as $token) {
            if (!$allowCompound && $token->raw === ';') {
                throw new SchemaException('每次只能应用一条 DDL', sqlOffset: $token->offset);
            }
        }
        return new TokenStream($tokens, $lexer->modes, $lexer->skipped, $endOffset);
    }

    /** @return list<Token> */
    private function tokens(?int $commentStart = null): array
    {
        $tokens = [];
        $space = '';
        $sql = $this->sql;
        while ($this->offset < strlen($sql)) {
            $start = $this->offset;
            if ($commentStart !== null && substr($sql, $start, 2) === '*/') {
                $this->offset += 2;
                return $tokens;
            }
            if (preg_match('~\G(?:\s+|(?:\#|--(?=\s))[^\r\n]*|/\*(?!!).*?\*/)~s', $sql, $m, 0, $start)) {
                $space .= trim($m[0]) === '' ? $m[0] : ' ';
                $this->offset += strlen($m[0]);
                continue;
            }
            if (substr($sql, $start, 3) === '/*!') {
                $this->offset += 3;
                if ($this->enabled($start)) {
                    array_push($tokens, ...$this->tokens($start));
                } else {
                    $end = strpos($sql, '*/', $this->offset);
                    if ($end === false) {
                        throw new SchemaException('可执行注释未闭合', sqlOffset: $start);
                    }
                    $this->offset = $end + 2;
                    $this->skipped = true;
                }
                $space = ' ';
                continue;
            }
            $char = $sql[$start];
            if ($char === "'" || $char === '"' || $char === '`') {
                $ident = $char === '`' || ($this->ansi && $char === '"');
                $kind = $ident ? TokenType::IDENTIFIER : TokenType::STRING;
                $value = $this->quoted($char, $ident);
            } elseif (preg_match("/\G(?:0x[0-9a-f]+|x'[0-9a-f]*'|0b[01]+|b'[01]*')(?![\w$])/i", $sql, $m, 0, $start)) {
                $kind = str_contains(strtolower(substr($m[0], 0, 2)), 'x') ? TokenType::HEX : TokenType::BIT;
                $value = rtrim(substr($m[0], 2), "'");
                $this->offset += strlen($m[0]);
            } elseif (preg_match('/\G(?:\d+(?:\.\d*)?|(?<![\w$\x80-\xff`"])\.\d+)(?:[eE][+-]?\d+)?(?![\w$\x80-\xff])/', $sql, $m, 0, $start)) {
                $kind = TokenType::NUMBER;
                $value = $m[0];
                $this->offset += strlen($value);
            } elseif (preg_match('/\G[\w$\x80-\xff]+/', $sql, $m, 0, $start)) {
                $kind = TokenType::WORD;
                $value = $m[0];
                $this->offset += strlen($value);
            } else {
                $kind = TokenType::SYMBOL;
                $value = substr($sql, $start, 2) === '->' ? (substr($sql, $start, 3) === '->>' ? '->>' : '->') : $char;
                $this->offset += strlen($value);
                if ($commentStart !== null && $char === ';') {
                    throw new SchemaException('每次只能应用一条 DDL', sqlOffset: $start);
                }
            }
            $tokens[] = new Token($kind, substr($sql, $start, $this->offset - $start), $value, $start, $space);
            $space = '';
        }
        if ($commentStart !== null) {
            throw new SchemaException('可执行注释未闭合', sqlOffset: $commentStart);
        }
        return $tokens;
    }

    private function enabled(int $commentStart): bool
    {
        $pattern = $this->version >= 80400 ? '/\G(?:\d{6}(?=\s)|\d{5})/' : '/\G\d{5}/';
        if (!preg_match($pattern, $this->sql, $m, 0, $this->offset)) {
            return true;
        }
        if ($this->version === null) {
            throw new SchemaException('版本条件注释缺少源 MySQL 版本', sqlOffset: $commentStart);
        }
        $this->offset += strlen($m[0]);
        return $this->version >= (int) $m[0];
    }

    private function quoted(string $quote, bool $identifier): string
    {
        $start = $this->offset++;
        $escape = !$identifier && !isset($this->modes['NO_BACKSLASH_ESCAPES']);
        $value = '';
        while ($this->offset < strlen($this->sql)) {
            $c = $this->sql[$this->offset++];
            if ($c === $quote) {
                if (($this->sql[$this->offset] ?? '') !== $quote) {
                    return $value;
                }
                ++$this->offset;
            } elseif ($escape && $c === '\\' && isset($this->sql[$this->offset])) {
                $c = $this->sql[$this->offset++];
                $c = match ($c) {
                    'n' => "\n", 'r' => "\r", 't' => "\t", '0' => "\0", 'b' => "\x08", 'Z' => "\x1a",
                    '%', '_' => '\\' . $c,
                    default => $c,
                };
            }
            $value .= $c;
        }
        throw new SchemaException("DDL 引号未闭合，字节位置 {$start}", sqlOffset: $start);
    }
}
