<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\SchemaException;

/** @internal 按原文匹配关键字和符号，读取标识符或字面量时返回解码后的值。 */
final class TokenStream
{
    private int $offset = 0;

    /** @param list<Token> $tokens */
    public function __construct(
        private readonly array $tokens,
        private readonly array $modes,
        public readonly bool $skippedVersion = false,
    ) {
    }

    public static function lex(string $sql, ?int $serverVersion = null, string $sqlMode = ''): self
    {
        return Lexer::scan($sql, $serverVersion, $sqlMode);
    }

    public function token(): ?Token
    {
        return $this->tokens[$this->offset] ?? null;
    }

    public function read(): Token
    {
        return $this->tokens[$this->offset++] ?? throw new SchemaException('DDL 意外结束');
    }

    public function source(): string
    {
        $sql = '';
        foreach ($this->tokens as $token) {
            $sql .= $token->leading . $token->raw;
        }
        return trim($sql);
    }

    private function slice(int $start, int $length): self
    {
        return new self(array_slice($this->tokens, $start, $length), $this->modes);
    }

    public function mode(string $name): bool
    {
        return isset($this->modes[$name]);
    }

    public function peek(): ?string
    {
        return $this->token()?->raw;
    }

    public function starts(string ...$keywords): bool
    {
        foreach ($keywords as $i => $word) {
            if (strcasecmp($this->tokens[$this->offset + $i]->raw ?? '', $word) !== 0) {
                return false;
            }
        }
        return true;
    }

    public function ifExists(bool $negate = false): bool
    {
        if (!$this->take('IF')) {
            return false;
        }
        if ($negate) {
            $this->expect('NOT');
        }
        $this->expect('EXISTS');
        return true;
    }

    public function qualifiedName(): string
    {
        $name = $this->identifier();
        while ($this->take('.')) {
            $name = $this->identifier();
        }
        return $name;
    }

    public function next(): string
    {
        return $this->read()->raw;
    }

    public function take(string $keyword): bool
    {
        if (strcasecmp($this->peek() ?? '', $keyword) !== 0) {
            return false;
        }
        ++$this->offset;
        return true;
    }

    public function expect(string $keyword): void
    {
        if (!$this->take($keyword)) {
            throw new SchemaException("DDL 缺少 {$keyword}");
        }
    }

    public function finish(): void
    {
        if ($this->peek() !== null) {
            throw new SchemaException('不支持的 DDL 片段：' . $this->peek());
        }
    }

    public function identifier(): string
    {
        $token = $this->read();
        if ($token->type === TokenType::WORD || $token->type === TokenType::IDENTIFIER
            || ($token->type === TokenType::NUMBER && preg_match('/^\d+$/D', $token->value))) {
            return $token->value;
        }
        throw new SchemaException("非法标识符：{$token->raw}");
    }

    public function value(): string
    {
        if ($this->token()?->type !== TokenType::STRING) {
            return $this->identifier();
        }
        $value = $this->read()->value;
        while ($this->token()?->type === TokenType::STRING) {
            $value .= $this->read()->value;
        }
        return $value;
    }

    /** 只在最外层的逗号处分割 ALTER 子句。 */
    public function clause(bool $alter = false): self
    {
        $start = $this->offset;
        while ($this->peek() !== null && $this->peek() !== ',') {
            if ($alter && ($this->starts('REMOVE', 'PARTITIONING') || $this->starts('PARTITION', 'BY'))) {
                break;
            }
            if ($this->peek() === '(') {
                $this->group();
            } else {
                $this->next();
            }
        }
        if ($this->offset === $start) {
            throw new SchemaException('空 ALTER 子句');
        }
        return $this->slice($start, $this->offset - $start);
    }

    /** 取出一对括号内的内容，允许嵌套表达式。 */
    public function group(): self
    {
        $this->expect('(');
        $start = $this->offset;
        $depth = 1;
        while ($depth > 0) {
            $token = $this->next();
            $depth += match ($token) { '(' => 1, ')' => -1, default => 0 };
        }
        return $this->slice($start, $this->offset - $start - 1);
    }
}
