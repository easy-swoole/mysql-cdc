<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\SchemaContext;

/** @internal 每次建立订阅结构时编制一次精确表名索引，匹配结果由 TABLE_MAP 复用。 */
final class TableFilter
{
    private readonly array $included;
    private readonly array $excluded;

    public function __construct(
        array $tables = [], array $excludeTables = [],
        private readonly array $patterns = [], private readonly array $excludePatterns = [],
    ) {
        $this->included = array_fill_keys($tables, true);
        $this->excluded = array_fill_keys($excludeTables, true);
    }

    public static function fromConfig(Config $config): self
    {
        return new self($config->getTables(), $config->getExcludeTables(),
            $config->getTablePatterns(), $config->getExcludeTablePatterns());
    }

    public function normalized(SchemaContext $context): self
    {
        if (!$context->lowerCaseTableNames) {
            return $this;
        }
        return new self(array_map($context->normalize(...), array_keys($this->included)),
            array_map($context->normalize(...), array_keys($this->excluded)), $this->patterns, $this->excludePatterns);
    }

    public function accepts(string $name): bool
    {
        if (isset($this->excluded[$name]) || self::matches($this->excludePatterns, $name)) {
            return false;
        }
        return (!$this->included && !$this->patterns) || isset($this->included[$name])
            || self::matches($this->patterns, $name);
    }

    private static function matches(array $patterns, string $name): bool
    {
        foreach ($patterns as $pattern) {
            $result = preg_match($pattern, $name);
            if ($result === false) {
                throw new BinlogException("表名 {$name} 正则匹配失败：" . preg_last_error_msg());
            }
            if ($result) {
                return true;
            }
        }
        return false;
    }
}
