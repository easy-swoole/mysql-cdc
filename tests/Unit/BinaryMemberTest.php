<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Schema\Table;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;

final class BinaryMemberTest extends SubscriptionTestCase
{
    private const XA = "X'61',X'',1";
    private const TYPES = ["enum(X'61',X'e9')", "set(X'00',X'ff')"];

    private static function assertMembers(Table $table): void
    {
        [$enum, $set] = $table->columns();
        self::assertSame('binary', $enum->charset);
        self::assertSame('binary', $set->charset);
        self::assertSame(['a', "\xe9"], $enum->columnType->members);
        self::assertSame(["\0", "\xff"], $set->columnType->members);
        self::assertSame(self::TYPES, array_column($table->getColumns(), 'COLUMN_TYPE'));
    }

    private function createAndRestart(): void
    {
        $sql = "CREATE TABLE t (e ENUM(X'61',X'E9') CHARACTER SET binary, s SET(X'00',X'FF') CHARACTER SET binary, PRIMARY KEY(s,e)) COLLATE utf8mb4_bin";
        $this->session->subscribe($this->initial, [$this->query($sql)], $this->store,
            new SubscriptionOptions(static function (Transaction $tx): void {
                self::assertMembers($tx->getEvents()[0]->getSchema());
            }));
        $this->store->close();
        $this->initial = $this->store->load();
        $this->session = new SubscriptionSession();
        self::assertSame($this->position, $this->initial->position);
        self::assertSame(self::TYPES, array_column($this->initial->tables['t'], 'COLUMN_TYPE'));
    }

    /** 两列均为 MYSQL_TYPE_STRING，元数据分别指向单字节 ENUM 和 SET。 */
    private function rows(?string $secondMember): array
    {
        $map = pack('Vvv', 1, 0, 1) . "\x04test\0\x01t\0\x02\xfe\xfe\x04\xf7\x01\xf8\x01\x00";
        if ($secondMember !== null) {
            $members = "\x02\x01a" . chr(strlen($secondMember)) . $secondMember;
            $map .= "\x06" . chr(strlen($members)) . $members . "\x05\x05\x02\x01\x00\x01\xff";
        }
        $row = pack('VvvvC', 1, 0, 1, 2, 2) . "\x03\x00\x02\x03";
        return [$this->nextEvent(EventType::TABLE_MAP, $map), $this->nextEvent(EventType::WRITE_ROWS, $row)];
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testMembersSurviveCheckpointAndXaRecovery(bool $full): void
    {
        $this->createAndRestart();
        $this->consume([$this->query('XA START ' . self::XA), ...$this->rows($full ? "\xe9" : null),
            $this->query('XA END ' . self::XA),
            $this->xaPrepare('a')]);
        $this->store->close();
        self::assertCount(1, $this->store->pendingXa());
        self::assertSame([$this->initial->position, $this->position], $this->writes());
        $prepared = $this->position;
        $expected = [$this->initial->tables['t'], $this->initial->schemaMetadata['tables']['t']];
        $seen = [];
        (new SubscriptionSession())->subscribe($this->store->load(), [$this->query('XA COMMIT ' . self::XA)],
            $this->store,
            new SubscriptionOptions(function (Transaction $tx) use (&$seen, $expected): void {
                self::assertTrue($tx->isCommitted());
                self::assertCount(1, $tx->getEvents());
                $event = $tx->getEvents()[0];
                self::assertMembers($event->getSchema());
                self::assertSame(['s', 'e'], $event->getPrimaryKey());
                self::assertSame('INNODB', $event->getSchema()->engine);
                self::assertSame('utf8mb4_bin', $event->getSchema()->collation);
                self::assertSame($expected, SnapshotCodec::encodeTable($event->getSchema()));
                self::assertCount(1, $this->store->pendingXa());
                $seen[] = array_map('bin2hex', $event->getAfter());
            }));
        self::assertSame([['e' => 'e9', 's' => '002cff']], $seen);
        self::assertSame([], $this->store->pendingXa());
        self::assertSame([$this->initial->position, $prepared, $this->position], $this->writes());
    }

    public function testBinaryConversionUsesOriginalColumnEncoding(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('test', "CREATE TABLE t (
            e ENUM(X'61',X'e9') CHARACTER SET latin1,
            s SET(X'61',X'c3a9') CHARACTER SET latin1,
            u ENUM('é') CHARACTER SET utf8mb4,
            v ENUM('é') CHARACTER SET utf16,
            b SET(X'00',X'ff') CHARACTER SET binary)");
        $before = $schema->getTable('test', 't');
        $schema->apply('test', 'ALTER TABLE t CONVERT TO CHARACTER SET binary');
        $table = $schema->getTable('test', 't');
        self::assertSame(['a', 'é'], $before->columns()[0]->columnType->members);
        self::assertSame(['a', "\xe9"], $table->columns()[0]->columnType->members);
        self::assertSame(['a', "\xc3\xa9"], $table->columns()[1]->columnType->members);
        self::assertSame(["\xc3\xa9"], $table->columns()[2]->columnType->members);
        self::assertSame(["\x00\xe9"], $table->columns()[3]->columnType->members);
        self::assertSame(["\x00", "\xff"], $table->columns()[4]->columnType->members);
        self::assertEquals($table, SnapshotCodec::decodeTable(...SnapshotCodec::encodeTable($table)));
    }

    public function testAmbiguousBinaryConversionCannotConfirmPartialStructure(): void
    {
        $this->session->subscribe($this->initial, [$this->query("CREATE TABLE t (
            e ENUM(X'e9') CHARACTER SET latin1, s SET(X'93fa') CHARACTER SET cp932)")],
            $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $this->initial = $this->store->load();
        $this->session = new SubscriptionSession();
        try {
            $this->consume([$this->query('ALTER TABLE t CONVERT TO CHARACTER SET binary')]);
            self::fail('无法确定原始成员字节时不能发布半份结构');
        } catch (BinlogException $error) {
            self::assertStringContainsString('无法还原 cp932', $error->getMessage());
        }
        self::assertEquals($this->initial, $this->store->load());
        self::assertSame([$this->initial->position], $this->writes());
    }

    public function testFullRejectsTranscodedBytesWithoutConfirming(): void
    {
        $this->createAndRestart();
        try {
            $this->consume([$this->query('BEGIN'), ...$this->rows("\xc3\xa9"), $this->query('COMMIT')]);
            self::fail('二进制成员被转码后必须停止');
        } catch (BinlogException $error) {
            self::assertStringContainsString('ENUM/SET 成员与 TABLE_MAP 不一致', $error->getMessage());
        }
        self::assertEquals($this->initial, $this->store->load());
    }

    #[TestWith([null, "enum('a',x'e9')", "set('\\0',x'ff')"])]
    #[TestWith(['binary', "enum('a','\xe9')", "set('\\0','\xff')"])]
    public function testDictionaryMembersRoundTripThroughSqlite(?string $charset, string $enum, string $set): void
    {
        $rows = [];
        foreach (['e' => $enum, 's' => $set] as $name => $type) {
            $rows[] = SnapshotCodec::normalizeDictionaryColumn([
                'COLUMN_NAME' => $name, 'COLUMN_TYPE' => $type, 'CHARACTER_SET_NAME' => $charset,
                'COLLATION_NAME' => $charset, 'ORDINAL_POSITION' => count($rows) + 1, 'IS_NULLABLE' => 'YES',
                'EXTRA' => '', 'GENERATION_EXPRESSION' => '',
            ]);
        }
        $metadata = ['collation' => 'utf8mb4_0900_ai_ci', 'primaryKey' => []];
        $checkpoint = new Checkpoint('source', 'test', 'log.1', 300, ['t' => $rows],
            ['collation' => $metadata['collation'], 'tables' => ['t' => $metadata]], 0);
        $this->store->initialize($checkpoint, true);
        $this->store->close();
        $saved = $this->store->load();
        self::assertMembers(SnapshotCodec::decodeTable($saved->tables['t'], $saved->schemaMetadata['tables']['t']));
    }

    #[TestWith(["enum('é')", 'utf8mb4', 'utf8mb4_bin'])]
    #[TestWith(['varbinary(12)', null, null])]
    public function testOtherDictionaryTypesRemainUnchanged(string $type, ?string $charset, ?string $collation): void
    {
        $row = ['COLUMN_TYPE' => $type, 'CHARACTER_SET_NAME' => $charset, 'COLLATION_NAME' => $collation];
        self::assertSame($row, SnapshotCodec::normalizeDictionaryColumn($row));
    }
}
