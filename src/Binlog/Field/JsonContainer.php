<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Field;

use EasySwoole\MysqlCdc\Exception\BinlogException;

/** @internal 显式区分数组和对象，避免数字键和空对象被 PHP 转为数组。 */
final class JsonContainer
{
    /** @param array<int|string, string|self> $values */
    public function __construct(public readonly bool $object, public array $values)
    {
    }

    public function render(int $depth = 1): string
    {
        if ($depth > 100) {
            throw new BinlogException('JSON 嵌套超过 100 层');
        }
        $parts = [];
        foreach ($this->values as $key => $node) {
            $value = $node instanceof self ? $node->render($depth + 1) : $node;
            $parts[] = $this->object ? json_encode((string) $key, BinaryJson::ENCODE) . ':' . $value : $value;
        }
        return ($this->object ? '{' : '[') . implode(',', $parts) . ($this->object ? '}' : ']');
    }
}
