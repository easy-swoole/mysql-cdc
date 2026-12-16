<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum;
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CreateTable;
use EasySwoole\MysqlCdc\Schema\Statement\DropTable;
use EasySwoole\MysqlCdc\Schema\Statement\RenameTable;
use EasySwoole\MysqlCdc\Schema\Statement\SkippedStatement;
use EasySwoole\MysqlCdc\Schema\Statement\TableName;
use EasySwoole\MysqlCdc\Schema\Statement\TruncateTable;
use EasySwoole\MysqlCdc\Tests\Support\RejectedDdl;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class DdlParserTest extends TestCase
{
    public function testVersionCommentsSelectStatementAndColumnAttributes(): void
    {
        self::assertInstanceOf(SkippedStatement::class, DdlParser::parse('/*note*/ /*!90000 ALTER TABLE t DROP a */', 80413));
        $stmt = DdlParser::parse("CREATE TABLE shard_1.20151214 (a DOUBLE DEFAULT .5E-2 /*!80023 COMMENT 'a;b' INVISIBLE */)", 80413);
        self::assertInstanceOf(CreateTable::class, $stmt);
        self::assertSame('20151214', $stmt->table->name);
        self::assertTrue($stmt->operations[0]->subject->attributes->invisible);
    }

    public function testAlterStatementRequiresNoExistingTable(): void
    {
        $stmt = DdlParser::parse('ALTER TABLE users CHANGE name nickname VARCHAR(64), ADD age INT AFTER nickname,
            DROP address, ADD UNIQUE KEY uk_name(nickname)');
        self::assertInstanceOf(AlterTable::class, $stmt);
        self::assertNull($stmt->table->database);
        self::assertSame([
            AlterOperationType::CHANGE_COLUMN, AlterOperationType::ADD_COLUMN,
            AlterOperationType::DROP_COLUMN, AlterOperationType::ADD_INDEX,
        ], array_column($stmt->operations, 'type'));
        [$change, $add, $drop, $index] = $stmt->operations;
        self::assertSame('name', $change->originalName);
        self::assertSame('nickname', $change->subject->name);
        self::assertSame(ColumnTypeEnum::VARCHAR, $change->subject->type->base);
        self::assertSame([64], $change->subject->type->arguments);
        self::assertNull($change->subject->charset);
        self::assertNull($change->subject->nullable);
        self::assertSame('nickname', $add->subject->after);
        self::assertSame('address', $drop->subject);
        self::assertTrue($index->subject->unique);
        self::assertSame(['nickname'], $index->subject->columns);
    }

    public function testEquivalentSqlHasTheSameOperations(): void
    {
        self::assertEquals(DdlParser::parse('CREATE UNIQUE INDEX ix ON t(v)'), DdlParser::parse('ALTER TABLE t ADD UNIQUE INDEX ix(v)'));
        self::assertEquals(DdlParser::parse('DROP INDEX ix ON t'), DdlParser::parse('ALTER TABLE t DROP KEY ix'));
        self::assertEquals(DdlParser::parse('ALTER TABLE t MODIFY a BIGINT'), DdlParser::parse('ALTER TABLE t CHANGE a a BIGINT'));
    }

    public function testTableOptionsKeepCharsetAndCollationAlongsideEngine(): void
    {
        $statement = DdlParser::parse('CREATE TABLE t (a VARCHAR(10)) ENGINE=Memory CHARSET=utf8mb4 COLLATE=utf8mb4_bin');
        self::assertSame('utf8mb4', $statement->options->charset);
        self::assertSame('utf8mb4_bin', $statement->options->collation);
        self::assertSame('MEMORY', $statement->options->engine);
    }

    public function testTableNamesPreserveQualifiersAndRenameOrder(): void
    {
        $rename = DdlParser::parse('RENAME TABLE shop.orders TO tmp, tmp TO archive.orders');
        self::assertInstanceOf(RenameTable::class, $rename);
        self::assertEquals([
            [new TableName('shop', 'orders'), new TableName(null, 'tmp')],
            [new TableName(null, 'tmp'), new TableName('archive', 'orders')],
        ], $rename->pairs);

        $drop = DdlParser::parse('DROP TABLE IF EXISTS shop.orders, tmp');
        self::assertInstanceOf(DropTable::class, $drop);
        self::assertTrue($drop->optional);
        self::assertEquals([new TableName('shop', 'orders'), new TableName(null, 'tmp')], $drop->tables);
        $truncate = DdlParser::parse('TRUNCATE TABLE archive.orders');
        self::assertInstanceOf(TruncateTable::class, $truncate);
        self::assertEquals(new TableName('archive', 'orders'), $truncate->table);
    }

    public function testOrderAndPartitionClausesKeepTheColumnOperations(): void
    {
        foreach (['ALTER TABLE t ADD b INT, ORDER BY id, b DESC', 'ALTER TABLE t ADD b INT REMOVE PARTITIONING'] as $ddl) {
            $stmt = DdlParser::parse($ddl);
            self::assertSame([AlterOperationType::ADD_COLUMN], array_column($stmt->operations, 'type'));
            self::assertSame('b', $stmt->operations[0]->subject->name);
        }
    }

    #[DataProviderExternal(RejectedDdl::class, 'statementErrors')]
    public function testRejectsUnsupportedStatementBeforeLookingUpTables(string $ddl, string $reason): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage($reason);
        DdlParser::parse($ddl);
    }
}
