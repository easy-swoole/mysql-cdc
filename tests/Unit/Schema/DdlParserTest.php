<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\AbstractInterface\DdlStatementInterface;
use EasySwoole\MysqlCdc\Schema\Enum\AlterOperationType;
use EasySwoole\MysqlCdc\Schema\Enum\ColumnTypeEnum;
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\Schema\Parser\Lexer;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\Statement\AlterTable;
use EasySwoole\MysqlCdc\Schema\Statement\CreateTable;
use EasySwoole\MysqlCdc\Schema\Statement\DropTable;
use EasySwoole\MysqlCdc\Schema\Statement\RenameTable;
use EasySwoole\MysqlCdc\Schema\Statement\SkippedStatement;
use EasySwoole\MysqlCdc\Schema\Statement\TableName;
use EasySwoole\MysqlCdc\Schema\Statement\TruncateTable;
use EasySwoole\MysqlCdc\Tests\Support\RejectedDdl;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class DdlParserTest extends TestCase
{
    public function testOnlyNonTargetObjectsCanReturnNull(): void
    {
        foreach (['CREATE SPATIAL REFERENCE SYSTEM 100', 'ALTER USER u', 'RENAME USER u TO v', 'DROP PROCEDURE p'] as $sql) {
            $tokens = Lexer::scan($sql);
            self::assertNull(DdlParser::tryParseTokens($tokens));
            self::assertSame(explode(' ', $sql)[0], $tokens->peek());
        }
        $this->expectException(SchemaException::class);
        DdlParser::tryParseTokens(Lexer::scan('ALTER TABLE t ADD missing_type'));
    }

    public function testSingleTableIsDeterminedByOriginalStatement(): void
    {
        foreach (['CREATE DATABASE db', 'ALTER DATABASE db COLLATE utf8mb4_bin', 'DROP DATABASE db',
            'DROP TABLE a, other.b', 'RENAME TABLE a TO tmp, b TO a',
            'ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE staging'] as $sql) {
            $statement = DdlParser::parse($sql);
            self::assertInstanceOf(DdlStatementInterface::class, $statement);
            self::assertFalse($statement->isSingleTable(), $sql);
        }
        foreach (['CREATE TABLE t (a INT)', 'ALTER TABLE t RENAME TO u', 'RENAME TABLE t TO u',
            'TRUNCATE t', 'DROP TABLE t', 'CREATE SPATIAL INDEX sx ON t(pt)'] as $sql) {
            $statement = DdlParser::parse($sql);
            self::assertInstanceOf(DdlStatementInterface::class, $statement);
            self::assertTrue($statement->isSingleTable(), $sql);
        }
    }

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
        self::assertSame('nickname', $index->subject->parts[0]->column);
    }

    public function testEquivalentSqlHasTheSameOperations(): void
    {
        self::assertEquals(DdlParser::parse('CREATE UNIQUE INDEX ix ON t(v)'), DdlParser::parse('ALTER TABLE t ADD UNIQUE INDEX ix(v)'));
        self::assertEquals(DdlParser::parse('DROP INDEX ix ON t'), DdlParser::parse('ALTER TABLE t DROP KEY ix'));
        $modify = DdlParser::parse('ALTER TABLE t MODIFY a BIGINT')->operations[0];
        $change = DdlParser::parse('ALTER TABLE t CHANGE a a BIGINT')->operations[0];
        self::assertSame(AlterOperationType::MODIFY_COLUMN, $modify->type);
        self::assertSame(AlterOperationType::CHANGE_COLUMN, $change->type);
        self::assertSame($modify->originalName, $change->originalName);
        self::assertEquals($modify->subject, $change->subject);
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

    public function testNamesInPartitionAndOrderListsRemainIdentifiers(): void
    {
        foreach ([
            'ALTER TABLE t DROP PARTITION p0, `ADD`, algorithm',
            'ALTER TABLE t ORDER BY id, `DROP`, engine DESC',
            'ALTER TABLE t ORDER BY id, modify',
        ] as $ddl) {
            self::assertSame([], DdlParser::parse($ddl)->operations);
        }
    }

    #[DataProviderExternal(RejectedDdl::class, 'statementErrors')]
    public function testRejectsUnsupportedStatementBeforeLookingUpTables(string $ddl, string $reason): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage($reason);
        DdlParser::parse($ddl);
    }

    public static function invalidSqlOffsets(): Generator
    {
        // 用左右两段拼接 SQL，错误位置始终是前半段的原始字节数。
        yield '未闭合引号' => ["CREATE TABLE 订单 (a ENUM(", "'a)", 'DDL 引号未闭合'];
        yield '多条语句' => ['DROP TABLE t', '; DROP TABLE u', '每次只能应用一条 DDL'];
        yield '缺少版本' => ['/* 前缀 */ ', '/*!80023 ALTER TABLE t DROP x */', '版本条件注释缺少源 MySQL 版本'];
        yield '未知类型' => ['CREATE TABLE t (a INT, b ', 'UNKNOWN)', '不支持的字段类型或参数：unknown'];
        yield '类型参数含小数' => ['ALTER TABLE 订单 ADD a INT, ADD b DECIMAL(12, ', '1.5)', '非法类型参数：1.5'];
        yield '索引前缀为零' => ['ALTER TABLE t ADD KEY ix (a, b(', '0))', '非法索引前缀长度'];
        yield '指数' => ['ALTER TABLE t COALESCE PARTITION ', '1e3', '非法分区数量'];
        yield '带引号数字' => ['ALTER TABLE t WAIT ', "'2' ADD x INT", '非法 WAIT 秒数'];
        yield '语句末尾' => ['ALTER TABLE 订单 ADD a INT, ', '', '缺少 ALTER TABLE 子句'];
        yield '分号' => ['ALTER TABLE t ADD x ', ';', 'DDL 意外结束'];
        yield '分组末尾' => ['CREATE TABLE t (a DECIMAL(10,', '))', 'DDL 意外结束'];
        yield '子句末尾' => ['ALTER TABLE t ADD a INT AFTER', ', ADD x INT', 'DDL 意外结束'];
        yield '表选项' => ['CREATE TABLE t (a INT) ', 'UNKNOWN=1', '不支持的表选项：UNKNOWN'];
        yield '分区列表' => ['ALTER TABLE t DROP PARTITION p0, ', 'ADD x INT', '不支持的 DDL 片段：ADD'];
        yield '注释中的错误' => ['ALTER TABLE t ADD a INT /*!80023 ', 'BOGUS */', '字段 a 不支持的属性：BOGUS', 80413];
    }

    #[DataProvider('invalidSqlOffsets')]
    public function testErrorOffsetReferencesOriginalSql(string $prefix, string $tail, string $reason, ?int $version = null): void
    {
        try {
            DdlParser::parse($prefix . $tail, $version);
            self::fail('预期解析失败');
        } catch (SchemaException $error) {
            self::assertStringStartsWith($reason, $error->getMessage());
            self::assertSame(strlen($prefix), $error->sqlOffset);
        }
    }

    public function testExceptionRetainsStandardConstructorArguments(): void
    {
        $cause = new \RuntimeException('原始错误');
        $error = new SchemaException('结构错误', 12, $cause);
        self::assertSame(12, $error->getCode());
        self::assertSame($cause, $error->getPrevious());
        self::assertNull($error->sqlOffset);
    }
}
