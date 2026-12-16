<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use EasySwoole\MysqlCdc\Schema\SchemaRepository;

trait ReplaysDdl
{
    /** 在每条 DDL 后更换仓库，保证后续语句只能使用已保存的结构。 */
    private function replayWithReload(array $statements): SchemaRepository
    {
        $schema = new SchemaRepository();
        $schema->apply('', 'CREATE DATABASE test');
        foreach ($statements as $ddl) {
            $schema = $this->applyAndReload($schema, $ddl);
        }
        return $schema;
    }

    private function applyAndReload(SchemaRepository $schema, string $ddl): SchemaRepository
    {
        $schema->apply('test', $ddl);
        $snapshot = $schema->snapshot('test');
        $copy = new SchemaRepository();
        $copy->load('test', $snapshot['tables'], $snapshot['metadata']);
        self::assertSame($snapshot, $copy->snapshot('test'), $ddl);
        return $copy;
    }
}
