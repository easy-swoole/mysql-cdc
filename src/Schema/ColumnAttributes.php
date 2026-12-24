<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\Schema\Enum\GeneratedType;

/** 已解析的列属性，可按数据字典格式导出 EXTRA。 */
final class ColumnAttributes
{
    public function __construct(
        public readonly ?GeneratedType $generated = null,
        public readonly string $expression = '',
        public readonly bool $expressionNormalized = true,
        public readonly bool $defaultGenerated = false,
        public readonly ?string $onUpdate = null,
        public readonly bool $autoIncrement = false,
        public readonly bool $notSecondary = false,
        public readonly bool $invisible = false,
    ) {
    }

    public function withFlags(?bool $invisible, ?bool $generatedDefault, ?string $onUpdate = null): self
    {
        return new self(
            $this->generated, $this->expression, $this->expressionNormalized,
            $generatedDefault ?? $this->defaultGenerated, $onUpdate ?? $this->onUpdate,
            $this->autoIncrement, $this->notSecondary, $invisible ?? $this->invisible,
        );
    }

    public function extra(): string
    {
        return implode(' ', array_filter([
            $this->generated ? $this->generated->name . ' GENERATED' : '',
            $this->defaultGenerated ? 'DEFAULT_GENERATED' : '',
            $this->onUpdate === null ? '' : 'on update ' . $this->onUpdate,
            $this->autoIncrement ? 'auto_increment' : '',
            $this->notSecondary ? 'NOT SECONDARY' : '',
            $this->invisible ? 'INVISIBLE' : '',
        ]));
    }
}
