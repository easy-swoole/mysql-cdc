<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema;

final class SchemaContext
{
    public function __construct(
        public readonly string $database,
        public readonly bool $lowerCaseTableNames = false,
        public readonly string $defaultCollation = 'utf8mb4_0900_ai_ci',
    ) {
    }

    public function normalize(string $name): string
    {
        return IdentifierCase::databaseOrTable($name, $this->lowerCaseTableNames);
    }
}
