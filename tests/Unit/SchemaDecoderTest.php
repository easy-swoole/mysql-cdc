<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class SchemaDecoderTest extends TestCase
{
    private static function checkpoint(bool $lower = false): Checkpoint
    {
        $repo = new SchemaRepository();
        $repo->apply('cdc_test', 'CREATE TABLE t (a INT, b INT)');
        $snapshot = $repo->snapshot('cdc_test');
        return new Checkpoint('uuid', 'cdc_test', 'binlog.000002', 157,
            $snapshot['tables'], $snapshot['metadata'], (int) $lower);
    }

    private static function events(string $file): array
    {
        $decoder = new EventDecoder($file === 'mysql84-none' ? Checksum::NONE : Checksum::CRC32);
        $lines = file(__DIR__ . "/../fixtures/binlog/{$file}.hex", FILE_IGNORE_NEW_LINES);
        return array_map(static fn(string $line) => $decoder->decode(hex2bin($line)), $lines);
    }

    private static function event(EventType $type, string $body = ''): Event
    {
        $raw = pack('VCVVVv', 123, $type->value, 12, 19 + strlen($body), 456, 0) . $body;
        return (new EventDecoder(Checksum::NONE))->decode($raw);
    }

    private static function query(string $sql, string $db = 'cdc_test', int $mode = 0, int $charset = 45): Event
    {
        $vars = pack('CPCvvv', 1, $mode, 4, $charset, $charset, $charset);
        return self::event(EventType::QUERY, pack('VVCvv', 1, 0, strlen($db), 0, strlen($vars))
            . $vars . $db . "\0" . $sql);
    }

    private static function map(int $id = 1, string $table = 't', string $db = 'cdc_test'): Event
    {
        return self::event(EventType::TABLE_MAP, pack('Vvv', $id, 0, 1)
            . chr(strlen($db)) . $db . "\0" . chr(strlen($table)) . $table . "\0\x02\x03\x03\x00\x03");
    }

    private static function write(int $id = 1, int $flags = 1): Event
    {
        return self::event(EventType::WRITE_ROWS, pack('VvvvCCCVV', $id, 0, $flags, 2, 2, 3, 0, 10, 20));
    }

    #[TestWith(['mysql80-crc32'])]
    #[TestWith(['mysql84-gtid-crc32'])]
    #[TestWith(['mysql84-none'])]
    public function testRealCreateInsertDropCanBeReplayedFromSameCheckpoint(string $file): void
    {
        $decoder = new SchemaDecoder(self::checkpoint());
        $events = self::events($file);
        for ($pass = 0; $pass < 2; ++$pass) {
            $rows = iterator_to_array($decoder->decode($events));
            self::assertCount(1, $rows);
            self::assertSame('probe', $rows[0]->table);
            self::assertSame($events[7], $rows[0]->event);
            self::assertSame(['id' => 1, 's' => 'abc'], $rows[0]->after);
        }
    }

    public function testVersionBelongsToEachFileAndSqlModeToEachQuery(): void
    {
        $first = self::events('mysql80-crc32');
        $next = self::events('mysql84-none');
        $events = [
            $first[1], self::query('/*!80400 ALTER TABLE t RENAME COLUMN a TO first_name */'),
            self::map(), self::write(), $first[11], $next[1],
            self::query('/*!80400 ALTER TABLE t RENAME COLUMN a TO first_name */'),
            self::query('/* 注释 */ ALTER TABLE "T" RENAME COLUMN "b" TO "B列"', 'CDC_TEST', 4),
            self::query("CREATE PROCEDURE p() BEGIN ALTER TABLE t DROP COLUMN first_name; SELECT 1; END"),
            self::query("CREATE VIEW v AS SELECT 'DROP TABLE t' AS name"),
            self::map(1, 'T', 'CDC_TEST'), self::write(),
        ];
        $rows = iterator_to_array((new SchemaDecoder(self::checkpoint(true)))->decode($events));
        self::assertSame(['a' => 10, 'b' => 20], $rows[0]->after);
        self::assertSame(['first_name' => 10, 'B列' => 20], $rows[1]->after);
    }

    public function testMixedDatabasesAndTableIdsAreScopedPerStatement(): void
    {
        $events = [
            self::query('ALTER TABLE elsewhere.t DROP COLUMN a'),
            self::query('CREATE TABLE cdc_test.copy LIKE cdc_test.t', ''),
            self::query('RENAME TABLE elsewhere.old TO elsewhere.other, cdc_test.copy TO cdc_test.u', 'elsewhere'),
            self::query('ALTER TABLE cdc_test.u CHANGE b c INT FIRST', 'elsewhere'),
            self::map(), self::map(2, 'u'), self::map(3, 't', 'elsewhere'),
            self::write(1, 0), self::write(2, 0), self::write(3),
            self::query('DROP TABLE elsewhere.other, t'),
            self::map(1, 'u'), self::write(),
        ];
        $rows = iterator_to_array((new SchemaDecoder(self::checkpoint()))->decode($events));
        self::assertSame(['t', 'u', 'u'], array_column($rows, 'table'));
        self::assertSame(['a' => 10, 'b' => 20], $rows[0]->after);
        self::assertSame(['c' => 10, 'a' => 20], $rows[1]->after);
        self::assertSame($rows[1]->schema, $rows[2]->schema);
    }

    public function testSparseUpdateUsesOriginalColumnPositionAndKeepsExplicitNull(): void
    {
        $update = self::event(EventType::UPDATE_ROWS, pack('VvvvC', 1, 0, 1, 2, 2)
            . "\x02\x01\x00" . pack('V', 12) . "\x01");
        $events = [self::query('ALTER TABLE t RENAME COLUMN b TO new_name'), self::map(), $update];
        $row = (new SchemaDecoder(self::checkpoint()))->decode($events)->current();
        self::assertSame(['new_name' => 12], $row->before);
        self::assertSame(['a' => null], $row->after);
    }

    public function testIndexOnlyChangesAfterDatabaseRecreationKeepTheNewCollationAndColumns(): void
    {
        $events = [
            self::query('DROP DATABASE cdc_test', ''),
            self::query('CREATE DATABASE cdc_test DEFAULT CHARSET latin1', ''),
            self::query('CREATE TABLE t (a INT, b INT)'),
            self::query('CREATE INDEX by_a ON t (a)'),
            self::map(), self::write(),
            self::query('DROP INDEX by_a ON t'),
            self::query('TRUNCATE TABLE t'),
            self::map(), self::write(),
        ];
        $rows = iterator_to_array((new SchemaDecoder(self::checkpoint()))->decode($events));
        self::assertSame('latin1_swedish_ci', $rows[0]->schema->collation);
        self::assertSame($rows[0]->schema->getColumns(), $rows[1]->schema->getColumns());
        self::assertSame($rows[0]->schema->getPrimaryKey(), $rows[1]->schema->getPrimaryKey());
    }

    public function testForeignCharsetIsFilteredOnlyForUnrelatedTables(): void
    {
        $events = [
            self::query("CREATE TABLE other.a (i INT) COMMENT '\xe9'", charset: 8),
            self::query("ALTER TABLE t COMMENT '\xe9'", 'other', charset: 8),
            self::query('CREATE TABLE other.copy LIKE cdc_test.t'),
            self::map(), self::write(),
        ];
        $rows = iterator_to_array((new SchemaDecoder(self::checkpoint()))->decode($events));
        self::assertSame(['a' => 10, 'b' => 20], $rows[0]->after);
    }

    public static function invalidStreams(): Generator
    {
        yield '缺少映射' => [[self::write()], 'TABLE_MAP'];
        yield '语句结束清除所有映射' => [[self::map(), self::map(2, 't', 'outside'), self::write(2), self::write()], 'TABLE_MAP'];
        yield '跨轮转复用映射' => [[self::map(), self::events('mysql80-crc32')[11], self::write()], 'binlog.000003'];
        yield '改名后复用映射' => [[self::map(), self::query('ALTER TABLE t RENAME COLUMN a TO c'), self::write()], 'TABLE_MAP'];
        yield '删除后仍使用旧表' => [[self::query('DROP TABLE t'), self::map()], '表不存在'];
        yield '列数不符' => [[self::query('ALTER TABLE t ADD c INT'), self::map()], '列数'];
        yield '不支持的 DDL' => [[self::query('CREATE TABLE u AS SELECT * FROM t')], '完整建表语句'];
        yield '跨库复制' => [[self::query('CREATE TABLE cdc_test.copy LIKE other.t')], '跨订阅库'];
        yield '非 UTF8 库名' => [[self::query("DROP TABLE `\xe9`.t", charset: 8)], 'UTF-8'];
        yield '跨库导入' => [[self::query('ALTER TABLE other.t RENAME TO cdc_test.imported')], '跨订阅库'];
        yield '版本缺失' => [[self::query('/*!80400 DROP TABLE t */')], '源 MySQL 版本'];
        yield '非 UTF8 字符集' => [[self::query("ALTER TABLE t RENAME COLUMN a TO `\xe9`", charset: 8)], 'UTF-8'];
        yield '语句格式写入' => [[self::query('INSERT INTO t VALUES (1,2)')], '数据变更'];
        yield '压缩事务缺少组头' => [[self::event(EventType::TRANSACTION_PAYLOAD)], '组头'];
        yield '增量 JSON 缺映射' => [[self::event(EventType::PARTIAL_UPDATE_ROWS,
            pack('VvvvC', 1, 0, 1, 2, 1) . "\1\1\0")], 'TABLE_MAP'];
    }

    #[DataProvider('invalidStreams')]
    public function testCannotContinueWithUncertainHistory(array $events, string $message): void
    {
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage($message);
        iterator_to_array((new SchemaDecoder(self::checkpoint()))->decode([...$events, self::map(), self::write()]));
    }
}
