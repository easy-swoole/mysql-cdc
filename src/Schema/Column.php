<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\Schema\Builder\Charset;
use EasySwoole\MysqlCdc\Schema\Builder\ColumnResolver;
use EasySwoole\MysqlCdc\Schema\Enum\GeneratedType;
use EasySwoole\MysqlCdc\Schema\Parser\Lexer;
use EasySwoole\MysqlCdc\Schema\Parser\TypeParser;

/** 结构中的列已解析完默认属性。保留原先的类型简写属性。 */
final class Column
{
    public readonly string $type;
    public readonly bool $unsigned;
    public readonly ?string $charset;
    public readonly ?int $length;
    public readonly ?int $scale;

    public function __construct(
        public readonly string $name,
        public readonly ColumnType $columnType,
        public readonly bool $nullable,
        public readonly ?string $collation,
        public readonly ColumnAttributes $attributes,
        public readonly int $position = 0,
        public readonly string $key = '',
    ) {
        $this->type = $columnType->base->value;
        $this->unsigned = $columnType->unsigned;
        $this->charset = $collation === null ? null : explode('_', $collation)[0];
        $this->length = $columnType->length;
        $this->scale = $columnType->scale;
    }

    public static function fromArray(array $row, bool $normalized = true): self
    {
        $s = Lexer::scan($row['COLUMN_TYPE']);
        $type = ColumnResolver::type(TypeParser::parse($s), $row['CHARACTER_SET_NAME'] ?? 'binary');
        $s->finish();
        return new self(
            $row['COLUMN_NAME'], $type, $row['IS_NULLABLE'] === 'YES', $row['COLLATION_NAME'],
            ColumnAttributes::fromArray($row, $normalized), $row['ORDINAL_POSITION'], $row['COLUMN_KEY'],
        );
    }

    public function toArray(): array
    {
        return [
            'COLUMN_NAME' => $this->name, 'COLUMN_TYPE' => $this->columnType->toColumnTypeString(),
            'IS_NULLABLE' => $this->nullable ? 'YES' : 'NO', 'CHARACTER_SET_NAME' => $this->charset,
            'COLLATION_NAME' => $this->collation, 'EXTRA' => $this->attributes->extra(),
            'GENERATION_EXPRESSION' => $this->attributes->expression,
            'ORDINAL_POSITION' => $this->position, 'COLUMN_KEY' => $this->key,
        ];
    }

    public function isVirtual(): bool
    {
        return $this->attributes->generated === GeneratedType::VIRTUAL;
    }

    public function isStored(): bool
    {
        return $this->attributes->generated === GeneratedType::STORED;
    }

    public function fractionalSecondsPrecision(): ?int
    {
        return $this->columnType->fsp;
    }

    public function members(): array
    {
        return $this->columnType->members;
    }

    /** 同名新增列接管旧索引时，MySQL 沿用原字段的键长度。 */
    public function keyLength(): ?int
    {
        $fraction = intdiv(($this->fractionalSecondsPrecision() ?? 0) + 1, 2);
        return match ($this->type) {
            'char', 'varchar', 'binary', 'varbinary' => $this->length,
            'tinyint', 'year' => 1,
            'smallint' => 2,
            'mediumint', 'date' => 3,
            'int', 'float' => 4,
            'double', 'bigint' => 8,
            'bit' => intdiv($this->length + 7, 8),
            'time' => 3 + $fraction,
            'timestamp' => 4 + $fraction,
            'datetime' => 5 + $fraction,
            'enum', 'set' => $this->memberKeyLength(),
            'decimal' => self::decimalBytes($this->length - $this->scale) + self::decimalBytes($this->scale),
            default => throw new SchemaException("无法推导原字段 {$this->name} 的索引长度"),
        };
    }

    private static function decimalBytes(int $digits): int
    {
        return intdiv($digits, 9) * 4 + [0,1,1,2,2,3,3,4,4][$digits % 9];
    }

    private function memberKeyLength(): ?int
    {
        $count = count($this->members());
        $bytes = $this->type === 'enum' ? ($count > 255 ? 2 : 1) : ($count > 32 ? 8 : intdiv($count + 7, 8));
        // 旧索引长度按原字符集折算为字符数，不足一个字符时不限制新列前缀。
        return intdiv($bytes, Charset::width($this->charset)) ?: null;
    }

    public function withName(string $name): self
    {
        return new self($name, $this->columnType, $this->nullable, $this->collation, $this->attributes, $this->position, $this->key);
    }

    public function withFlags(?bool $invisible = null, ?bool $generatedDefault = null): self
    {
        $attributes = $this->attributes->withFlags($invisible, $generatedDefault);
        return new self($this->name, $this->columnType, $this->nullable, $this->collation, $attributes, $this->position, $this->key);
    }

    public function atPosition(int $position, string $key): array
    {
        return $this->withPosition($position, $key)->toArray();
    }

    public function withPosition(int $position, string $key): self
    {
        return new self($this->name, $this->columnType, $key !== 'PRI' && $this->nullable, $this->collation, $this->attributes, $position, $key);
    }
}
