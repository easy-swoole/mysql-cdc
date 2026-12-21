<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\Schema\Table;
use EasySwoole\MysqlCdc\SubscriptionSession;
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
        $sql = "CREATE TABLE t (e ENUM(X'61',X'E9') CHARACTER SET binary, s SET(X'00',X'FF') CHARACTER SET binary)";
        $this->session->run($this->initial, [self::query(400, $sql)], $this->store, static function (Transaction $tx): void {
            self::assertMembers($tx->getEvents()[0]->getSchema());
        });
        $this->store->close();
        $this->initial = $this->store->load();
        $this->session = new SubscriptionSession();
        self::assertSame(400, $this->initial->position);
        self::assertSame(self::TYPES, array_column($this->initial->tables['t'], 'COLUMN_TYPE'));
    }

    /** 两列均为 MYSQL_TYPE_STRING，元数据分别指向单字节 ENUM 和 SET。 */
    private static function rows(?string $secondMember): array
    {
        $map = pack('Vvv', 1, 0, 1) . "\x04test\0\x01t\0\x02\xfe\xfe\x04\xf7\x01\xf8\x01\x03";
        if ($secondMember !== null) {
            $members = "\x02\x01a" . chr(strlen($secondMember)) . $secondMember;
            $map .= "\x06" . chr(strlen($members)) . $members . "\x05\x05\x02\x01\x00\x01\xff";
        }
        $row = pack('VvvvC', 1, 0, 1, 2, 2) . "\x03\x00\x02\x03";
        return [self::event(EventType::TABLE_MAP, $map, 600), self::event(EventType::WRITE_ROWS, $row, 700)];
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testMembersSurviveCheckpointAndXaRecovery(bool $full): void
    {
        $this->createAndRestart();
        $this->consume([self::query(500, 'XA START ' . self::XA), ...self::rows($full ? "\xe9" : null),
            self::query(800, 'XA END ' . self::XA),
            self::event(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . 'a', 900)]);
        $this->store->close();
        self::assertCount(1, $this->store->pendingXa());
        self::assertSame([400, 900], $this->writes());
        $seen = [];
        (new SubscriptionSession())->run($this->store->load(), [self::query(1000, 'XA COMMIT ' . self::XA)],
            $this->store, static function (Transaction $tx) use (&$seen): void {
                self::assertTrue($tx->isCommitted());
                self::assertCount(1, $tx->getEvents());
                $event = $tx->getEvents()[0];
                self::assertMembers($event->getSchema());
                $seen[] = array_map('bin2hex', $event->getAfter());
            });
        self::assertSame([['e' => 'e9', 's' => '002cff']], $seen);
        self::assertSame([], $this->store->pendingXa());
        self::assertSame([400, 900, 1000], $this->writes());
    }

    public function testFullRejectsTranscodedBytesWithoutConfirming(): void
    {
        $this->createAndRestart();
        try {
            $this->consume([self::query(500, 'BEGIN'), ...self::rows("\xc3\xa9"), self::query(800, 'COMMIT')]);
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
                'COLUMN_KEY' => '', 'EXTRA' => '', 'GENERATION_EXPRESSION' => '',
            ]);
        }
        $metadata = ['collation' => 'utf8mb4_0900_ai_ci', 'indexes' => []];
        $checkpoint = new Checkpoint('source', 'test', 'log.1', 300, ['t' => $rows],
            ['collation' => $metadata['collation'], 'tables' => ['t' => $metadata]], 0,
            historyDigest: $this->initial->historyDigest);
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
