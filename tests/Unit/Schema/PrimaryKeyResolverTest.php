<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Tests\Support\ReplaysDdl;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class PrimaryKeyResolverTest extends TestCase
{
    use ReplaysDdl;

    public function testSecondaryIndexesDoNotBecomePrimary(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE t (a INT NOT NULL UNIQUE, b INT NOT NULL UNIQUE, c INT, KEY ix(c))',
            'ALTER TABLE t RENAME INDEX a TO z',
            'ALTER TABLE t DROP INDEX z, ADD UNIQUE KEY (a,b)',
            'CREATE TABLE copied LIKE t',
        ]);
        foreach (['t', 'copied'] as $name) {
            $table = $schema->getTable('test', $name);
            self::assertSame([], $table->getPrimaryKey());
            self::assertSame([], array_column($table->getColumns(), 'COLUMN_KEY'));
            self::assertSame(['collation', 'primaryKey'], array_keys($schema->snapshot('test')['metadata']['tables'][$name]));
        }
    }

    #[TestWith(['DROP PRIMARY KEY, ADD PRIMARY KEY(a,b)'])]
    #[TestWith(['ADD PRIMARY KEY(a,b), DROP PRIMARY KEY'])]
    public function testMixedAlterUsesNewPrimaryInKeyOrder(string $change): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)',
            "ALTER TABLE t ADD KEY ix(a), MODIFY b INT FIRST, {$change}, ADD UNIQUE KEY uk(id)",
            'CREATE TABLE copied LIKE t',
            'ALTER TABLE t DROP INDEX `PRIMARY`',
        ]);
        $copy = $schema->getTable('test', 'copied');
        self::assertSame(['b','id','a'], $copy->getColumnNames());
        self::assertSame(['a','b'], $copy->getPrimaryKey());
        self::assertSame(['NO','NO','NO'], array_column($copy->getColumns(), 'IS_NULLABLE'));
        self::assertSame([], $schema->getTable('test', 't')->getPrimaryKey());
    }

    public function testDropAndRenamePreservePrefixAndDirection(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE t (a INT, b VARCHAR(32), c INT, PRIMARY KEY(a,b(5) DESC,c))',
            'ALTER TABLE t DROP a, RENAME COLUMN b TO code',
        ]);
        $table = $schema->getTable('test', 't');
        self::assertSame(['code', 'c'], $table->getPrimaryKey());
        self::assertSame(5, $table->primaryKey[0]->prefixLength);
        self::assertTrue($table->primaryKey[0]->descending);
        self::assertFalse($table->primaryKey[1]->descending);
        $schema->apply('test', 'ALTER TABLE t MODIFY code VARCHAR(5)');
        self::assertNull($schema->getTable('test', 't')->primaryKey[0]->prefixLength);
    }

    #[TestWith(['BIT(9)', 2])]
    #[TestWith(['DECIMAL(12,4)', 6])]
    #[TestWith(['TIMESTAMP(3)', 6])]
    #[TestWith(['DATETIME(6)', 8])]
    #[TestWith(['VARCHAR(16)', 16])]
    public function testOldKeyLengthOnSameNameReplacement(string $type, int $length): void
    {
        $schema = $this->replayWithReload([
            "CREATE TABLE t (a {$type} PRIMARY KEY, b INT)",
            'ALTER TABLE t RENAME COLUMN a TO old_a, ADD a VARCHAR(64) NOT NULL FIRST',
        ]);
        $table = $schema->getTable('test', 't');
        self::assertSame(['a'], $table->getPrimaryKey());
        self::assertSame($length, $table->primaryKey[0]->prefixLength);
    }
}
