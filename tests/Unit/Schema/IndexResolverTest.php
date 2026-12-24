<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Schema\Builder\IndexBinder;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\ReplaysDdl;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class IndexResolverTest extends TestCase
{
    use ReplaysDdl;

    #[TestWith(['KEY ab (a DESC,b)', true])]
    #[TestWith(['UNIQUE KEY ab (a DESC,b)', true])]
    #[TestWith(['PRIMARY KEY (a DESC,b)', true])]
    #[TestWith(['KEY ab (a,b DESC)', false])]
    public function testForeignKeyCoverageOnlyChecksLeadingParts(string $key, bool $keep): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE p (id INT PRIMARY KEY)',
            'CREATE TABLE t (a INT,b INT,CONSTRAINT fk FOREIGN KEY ix(a) REFERENCES p(id))',
            "ALTER TABLE t ADD {$key}",
            'ALTER TABLE t ADD c INT',
        ]);
        $table = $schema->getTable('test', 't');
        self::assertSame($keep ? ['fk'] : [], $table->implicitIndexes);
        $index = $table->indexes()['ab'] ?? $table->indexes()['PRIMARY'];
        self::assertSame(!$keep, $index->canSupportForeignKey(['a']));
        self::assertFalse($index->canSupportForeignKey(['a', 'b']));
        self::assertFalse($index->isImplicitCandidate());
    }

    public function testForeignKeyNamesAreIndependentFromCoveringIndexes(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE p (id INT PRIMARY KEY)',
            'CREATE TABLE t (a INT,b INT,c INT,d INT, KEY kd(d), CONSTRAINT fk FOREIGN KEY ix(a) REFERENCES p(id),
                FOREIGN KEY ib(b) REFERENCES p(id), FOREIGN KEY (c) REFERENCES p(id))',
            'ALTER TABLE t ADD CONSTRAINT covered FOREIGN KEY other(d) REFERENCES p(id)',
        ]);
        self::assertSame(['fk', 'ib', 'c'], $schema->getTable('test', 't')->implicitIndexes);
        $schema->apply('test', 'ALTER TABLE t RENAME INDEX fk TO changed');
        self::assertSame(['kd', 'changed', 'ib', 'c'], array_keys($schema->getTable('test', 't')->indexes()));
    }

    public function testDirectionFollowsMembersAcrossReload(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE t (a INT,b VARCHAR(16),c INT,KEY ix(a,b(5) DESC,c ASC), KEY fx ((c+1) DESC))',
            'ALTER TABLE t DROP a, RENAME COLUMN b TO code',
        ]);
        $indexes = $schema->getTable('test', 't')->getIndexes();
        self::assertSame(['unique' => false, 'columns' => ['code', 'c'], 'prefixes' => [5], 'descending' => [true]], $indexes['ix']);
        self::assertSame(['unique' => false, 'columns' => [null], 'descending' => [true]], $indexes['fx']);
    }

    public function testIndexesBindAfterFinalColumnOrder(): void
    {
        foreach ([' FIRST' => 'a', '' => 'x'] as $move => $primary) {
            $schema = $this->replayWithReload([
                'CREATE TABLE t (id INT, a INT PRIMARY KEY)',
                "ALTER TABLE t CHANGE a x INT, ADD a INT{$move}, ADD INDEX new_x (x)",
            ]);
            $t = $schema->getTable('test', 't');
            self::assertSame([$primary], $t->getPrimaryKey());
            self::assertSame('NO', $t->getColumn($primary)['IS_NULLABLE']);
            self::assertSame(['x'], $t->indexes()['new_x']->columns());
        }
        $schema = $this->replayWithReload([
            'CREATE TABLE t (id SERIAL PRIMARY KEY, a INT, KEY b(a), b INT UNIQUE)',
            'ALTER TABLE t MODIFY b INT UNIQUE',
        ]);
        $indexes = $schema->getTable('test', 't')->indexes();
        foreach (['PRIMARY','id','b_2','b_3'] as $key) {
            self::assertTrue($indexes[$key]->unique);
        }
        self::assertFalse($indexes['b']->unique);
    }

    public function testIndexAlgorithmsFollowFinalEngineAcrossReload(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT) ENGINE=HEAP');
        $schema->apply('db', 'CREATE INDEX ia USING BTREE ON t(a)');
        $statement = DdlParser::parse('CREATE INDEX ib ON t(b) USING HASH');
        self::assertSame(IndexType::HASH, $statement->operations[0]->subject->kind);
        self::assertTrue($statement->operations[0]->subject->explicitAlgorithm);
        $schema->applyStatement('db', $statement);
        $table = $schema->getTable('db', 't');
        self::assertSame('MEMORY', $table->engine);
        self::assertSame(IndexType::HASH, $table->indexes()['PRIMARY']->kind);
        self::assertFalse($table->indexes()['PRIMARY']->explicitAlgorithm);
        self::assertSame(IndexType::BTREE, $table->indexes()['ia']->kind);
        self::assertTrue($table->indexes()['ib']->explicitAlgorithm);

        $schema->apply('db', 'ALTER TABLE t ENGINE=InnoDB');
        $snapshot = $schema->snapshot('db');
        $copy = new SchemaRepository();
        $copy->load('db', $snapshot['tables'], $snapshot['metadata']);
        $indexes = $copy->getTable('db', 't')->indexes();
        self::assertSame(IndexType::BTREE, $indexes['ib']->kind);
        self::assertFalse($indexes['ib']->explicitAlgorithm);
        self::assertTrue($indexes['ia']->explicitAlgorithm);
        $copy->apply('db', 'ALTER TABLE t ADD c INT UNIQUE, ENGINE=MEMORY');
        $indexes = $copy->getTable('db', 't')->indexes();
        self::assertSame(IndexType::BTREE, $indexes['ia']->kind);
        self::assertSame(IndexType::HASH, $indexes['ib']->kind);
        self::assertSame(IndexType::HASH, $indexes['c']->kind);
    }

    public function testEnumAndSetIndexLengthUsesOriginalCharset(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', "CREATE TABLE t (a ENUM('a','b'), b SET('a','b') CHARSET latin1, KEY a(a), KEY b(b))");
        $schema->apply('db', 'ALTER TABLE t DROP a, ADD a VARCHAR(64), DROP b, ADD b VARCHAR(64)');
        $indexes = $schema->getTable('db', 't')->indexes();
        self::assertSame([], $indexes['a']->toArray()['prefixes'] ?? []);
        self::assertSame([1], $indexes['b']->toArray()['prefixes'] ?? []);
    }

    public function testOnlyImplicitForeignKeyIndexIsReplacedByCoveringIndex(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE p (id INT PRIMARY KEY)',
            'CREATE TABLE child (a INT, b INT, KEY keep_b (b), CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES p(id),
                CONSTRAINT fk_b FOREIGN KEY (b) REFERENCES p(id))',
        ]);
        $before = $schema->getTable('test', 'child');
        self::assertSame(['fk_a'], $before->implicitIndexes);
        self::assertSame(['a'], $before->indexes()['fk_a']->columns());
        self::assertFalse($before->indexes()['keep_b']->implicit);

        $schema->apply('test', 'ALTER TABLE child ADD KEY ab (a,b), ADD KEY ba (b,a)');
        $after = $schema->getTable('test', 'child');
        self::assertSame([], $after->implicitIndexes);
        self::assertSame(['keep_b', 'ab', 'ba'], array_keys($after->indexes()));
        self::assertSame(['b'], $after->indexes()['keep_b']->columns());
    }

    #[TestWith(['RENAME INDEX k TO k2', 'k2'])]
    #[TestWith(['RENAME INDEX k TO k', 'k'])]
    #[TestWith(['RENAME KEY k TO K', 'K'])]
    #[TestWith(['RENAME INDEX k TO k2, ADD KEY ab(a,b)', 'k2'])]
    #[TestWith(['ADD KEY ab(a,b), RENAME INDEX k TO k2', 'k2'])]
    public function testRenameClearsImplicitOriginBeforeCoverage(string $alter, string $name): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE p (id INT PRIMARY KEY)',
            'CREATE TABLE t (a INT, b INT, CONSTRAINT k FOREIGN KEY (a) REFERENCES p(id))',
            "ALTER TABLE t {$alter}",
        ]);
        $table = $schema->getTable('test', 't');
        self::assertSame([], $table->implicitIndexes);
        if (!isset($table->indexes()['ab'])) {
            $schema = $this->applyAndReload($schema, 'ALTER TABLE t ADD KEY ab(a,b)');
        }
        self::assertSame([$name, 'ab'], array_keys($schema->getTable('test', 't')->indexes()));
        $schema->apply('test', "ALTER TABLE t DROP KEY {$name}");
        self::assertSame(['ab'], array_keys($schema->getTable('test', 't')->indexes()));
    }

    public function testRenameOnlyClearsOriginOfTheRenamedIndex(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE p (id INT PRIMARY KEY)',
            'CREATE TABLE t (a INT, b INT, CONSTRAINT ka FOREIGN KEY (a) REFERENCES p(id),
                CONSTRAINT kb FOREIGN KEY (b) REFERENCES p(id))',
            'ALTER TABLE t RENAME INDEX ka TO other',
            'ALTER TABLE t RENAME INDEX other TO ka',
            'RENAME TABLE t TO t2',
            'ALTER TABLE t2 RENAME COLUMN b TO bb',
            'ALTER TABLE t2 ALTER INDEX kb INVISIBLE',
        ]);
        self::assertSame(['kb'], $schema->getTable('test', 't2')->implicitIndexes);
        $schema->apply('test', 'ALTER TABLE t2 ADD KEY ab(a,bb), ADD KEY ba(bb,a)');
        self::assertSame(['ka', 'ab', 'ba'], array_keys($schema->getTable('test', 't2')->indexes()));
    }

    public function testDisplayedPrimaryKeyDoesNotInventAnExplicitPrimaryIndex(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE t (a INT NOT NULL UNIQUE, b INT NOT NULL UNIQUE, c INT, d INT, KEY cd (c,d))',
            'ALTER TABLE t RENAME INDEX a TO z',
        ]);
        $table = $schema->getTable('test', 't');
        self::assertSame([], $table->getPrimaryKey());
        self::assertSame(['z', 'b', 'cd'], array_keys($table->indexes()));
        self::assertSame(['PRI', 'UNI', 'MUL', ''], array_column($table->getColumns(), 'COLUMN_KEY'));
        $schema->apply('test', 'ALTER TABLE t DROP INDEX z');
        self::assertSame(['', 'PRI', 'MUL', ''], array_column($schema->getTable('test', 't')->getColumns(), 'COLUMN_KEY'));
    }

    public function testDroppingLeadingMemberMovesPrefixToTheRemainingColumn(): void
    {
        $schema = $this->replayWithReload([
            'CREATE TABLE t (id INT, code VARCHAR(64), INDEX ix (id, code(5)))',
            'ALTER TABLE t DROP id, RENAME INDEX ix TO ix_code',
        ]);
        $index = $schema->getTable('test', 't')->indexes()['ix_code'];
        self::assertSame(['code'], $index->columns());
        self::assertSame([5], $index->toArray()['prefixes'] ?? []);
        $schema->apply('test', 'ALTER TABLE t MODIFY code VARCHAR(5)');
        self::assertSame([], $schema->getTable('test', 't')->indexes()['ix_code']->toArray()['prefixes'] ?? []);
    }

    public function testOriginalKeyLengthsIncludeFractionalAndPackedBytes(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('db', 'CREATE TABLE t (a BIT(9), b DECIMAL(12,4), c TIMESTAMP(3), d DATETIME(6), e VARCHAR(16))');
        $columns = $schema->getTable('db', 't')->columns();
        self::assertSame([2, 6, 6, 8, 16], array_map(IndexBinder::keyLength(...), $columns));
    }
}
