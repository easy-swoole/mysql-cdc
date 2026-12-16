<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

use EasySwoole\MysqlCdc\Schema\Enum\GeneratedType;

/** 只在与数据字典交换数据时读写 EXTRA。 */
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

    public function withFlags(?bool $invisible, ?bool $generatedDefault): self
    {
        return new self(
            $this->generated, $this->expression, $this->expressionNormalized,
            $generatedDefault ?? $this->defaultGenerated, $this->onUpdate,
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

    public static function fromArray(array $row, bool $normalized = true): self
    {
        $extra = $row['EXTRA'];
        $generated = match (true) {
            str_contains($extra, 'VIRTUAL GENERATED') => GeneratedType::VIRTUAL,
            str_contains($extra, 'STORED GENERATED') => GeneratedType::STORED,
            default => null,
        };
        preg_match('/on update (\S+)/i', $extra, $matches);
        return new self(
            $generated, $row['GENERATION_EXPRESSION'] ?? '', $normalized,
            str_contains($extra, 'DEFAULT_GENERATED'), $matches[1] ?? null,
            str_contains($extra, 'auto_increment'), str_contains($extra, 'NOT SECONDARY'),
            str_contains($extra, 'INVISIBLE'),
        );
    }
}
