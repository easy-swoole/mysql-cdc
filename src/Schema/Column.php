<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\Schema\Builder\Charset;
use EasySwoole\MysqlCdc\Schema\Enum\GeneratedType;

/** 结构中的列已解析完默认属性。 */
final class Column
{
    public readonly ?string $charset;

    public function __construct(
        public readonly string $name,
        public readonly ColumnType $columnType,
        public readonly bool $nullable,
        public readonly ?string $collation,
        public readonly ColumnAttributes $attributes,
        public readonly int $position = 0,
        public readonly string $key = '',
    ) {
        $this->charset = $collation === null ? null : Charset::fromCollation($collation);
    }

    public function toArray(): array
    {
        return [
            'COLUMN_NAME' => $this->name, 'COLUMN_TYPE' => $this->columnType->toColumnTypeString($this->charset === 'binary'),
            'IS_NULLABLE' => $this->nullable ? 'YES' : 'NO', 'CHARACTER_SET_NAME' => $this->charset,
            'COLLATION_NAME' => $this->collation, 'EXTRA' => $this->attributes->extra(),
            'GENERATION_EXPRESSION' => $this->attributes->expression,
            'ORDINAL_POSITION' => $this->position, 'COLUMN_KEY' => $this->key,
        ];
    }

    public function isWritable(): bool
    {
        return !$this->isVirtual() && !$this->isStored();
    }

    public function isVirtual(): bool
    {
        return $this->attributes->generated === GeneratedType::VIRTUAL;
    }

    public function isStored(): bool
    {
        return $this->attributes->generated === GeneratedType::STORED;
    }

    public function withName(string $name): self
    {
        return new self($name, $this->columnType, $this->nullable, $this->collation, $this->attributes, $this->position, $this->key);
    }

    public function withFlags(?bool $invisible = null, ?bool $generatedDefault = null, ?string $onUpdate = null): self
    {
        $attributes = $this->attributes->withFlags($invisible, $generatedDefault, $onUpdate);
        return new self($this->name, $this->columnType, $this->nullable, $this->collation, $attributes, $this->position, $this->key);
    }

    public function withPosition(int $position, string $key): self
    {
        return new self($this->name, $this->columnType, $key !== 'PRI' && $this->nullable, $this->collation, $this->attributes, $position, $key);
    }
}
