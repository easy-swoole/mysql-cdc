<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\TableName;

/** @internal 按原文匹配关键字和符号，读取标识符或字面量时返回解码后的值。 */
final class TokenStream
{
    private int $offset = 0;

    /** @param list<Token> $tokens */
    public function __construct(
        private readonly array $tokens,
        private readonly array $modes,
        public readonly bool $skippedVersion = false,
        private readonly ?int $endOffset = null,
    ) {
    }

    public function token(): ?Token
    {
        return $this->tokens[$this->offset] ?? null;
    }

    /** 子流沿用原 SQL 的字节位置，读到末尾时指向右括号、分隔符或输入末尾。 */
    public function sqlOffset(): ?int
    {
        return $this->token()?->offset ?? $this->endOffset;
    }

    public function error(string $message): SchemaException
    {
        return new SchemaException($message, sqlOffset: $this->sqlOffset());
    }

    public function read(): Token
    {
        $token = $this->token() ?? throw $this->error('DDL 意外结束');
        ++$this->offset;
        return $token;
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
        $end = $this->tokens[$start + $length]->offset ?? $this->endOffset;
        return new self(array_slice($this->tokens, $start, $length), $this->modes, endOffset: $end);
    }

    public function mode(string $name): bool
    {
        return isset($this->modes[$name]);
    }

    public function peek(): ?string
    {
        return $this->token()?->raw;
    }

    /** 只匹配未引用的关键字，保留反引号标识符和字符串的含义。 */
    public function isWord(string ...$keywords): bool
    {
        $token = $this->token();
        if ($token?->type !== TokenType::WORD) {
            return false;
        }
        foreach ($keywords as $keyword) {
            if (strcasecmp($token->raw, $keyword) === 0) {
                return true;
            }
        }
        return false;
    }

    public function takeAny(string ...$keywords): bool
    {
        if (!$this->isWord(...$keywords)) {
            return false;
        }
        ++$this->offset;
        return true;
    }

    /** NUMBER 也包含小数和指数。正整数位置沿用分区数量、索引前缀的非零首位限制。 */
    public function uint(bool $positive = false, string $message = '非法无符号整数'): int
    {
        $token = $this->read();
        if ($token->type !== TokenType::NUMBER || !preg_match('/^[0-9]+$/D', $token->raw)
            || ($positive && $token->raw[0] === '0')) {
            throw new SchemaException($message, sqlOffset: $token->offset);
        }
        return (int) $token->raw;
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

    /** ALTER 的分区名和排序列都允许逗号。遇到新操作时在其关键字处报错。 */
    public function takeNameSeparator(): bool
    {
        if (!$this->take(',')) {
            return false;
        }
        if ($this->isWord('ADD', 'ALTER', 'CHANGE', 'DROP', 'RENAME', 'CONVERT', 'ORDER')
            || ($this->tokens[$this->offset + 1]->raw ?? null) === '=') {
            throw $this->error('不支持的 DDL 片段：' . $this->peek());
        }
        return true;
    }

    public function tableName(): TableName
    {
        $this->take('.');
        $first = $this->identifier();
        return $this->take('.') ? new TableName($first, $this->identifier()) : new TableName(null, $first);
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
            throw $this->error("DDL 缺少 {$keyword}");
        }
    }

    public function finish(): void
    {
        if ($this->peek() !== null) {
            throw $this->error('不支持的 DDL 片段：' . $this->peek());
        }
    }

    public function identifier(): string
    {
        $token = $this->read();
        if ($token->type === TokenType::WORD || $token->type === TokenType::IDENTIFIER
            || ($token->type === TokenType::NUMBER && preg_match('/^\d+$/D', $token->value))) {
            return $token->value;
        }
        throw new SchemaException("非法标识符：{$token->raw}", sqlOffset: $token->offset);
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
                $this->skipGroup();
            } else {
                $this->next();
            }
        }
        if ($this->offset === $start) {
            throw $this->error('空 ALTER 子句');
        }
        return $this->slice($start, $this->offset - $start);
    }

    /** 取出一对括号内的内容，允许嵌套表达式。 */
    public function group(): self
    {
        $start = $this->offset + 1;
        $this->skipGroup();
        return $this->slice($start, $this->offset - $start - 1);
    }

    /** 切分子句时只跳过括号内容，避免为即将丢弃的子流复制数组。 */
    public function skipGroup(): void
    {
        $this->expect('(');
        $depth = 1;
        while ($depth > 0) {
            $token = $this->next();
            $depth += match ($token) { '(' => 1, ')' => -1, default => 0 };
        }
    }
}
