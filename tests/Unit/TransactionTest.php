<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Tests\Support\FileProgress;
use EasySwoole\MysqlCdc\TransactionStatus;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class TransactionTest extends TestCase
{
    private static function checkpoint(): Checkpoint
    {
        return new Checkpoint('source', 'cdc_test', 'binlog.000002', 157, [],
            ['collation' => 'utf8mb4_0900_ai_ci', 'tables' => []], 0);
    }

    private static function stream(string $file = 'mysql80-crc32'): array
    {
        $decoder = new EventDecoder($file === 'mysql84-none' ? Checksum::NONE : Checksum::CRC32);
        $lines = file(__DIR__ . "/../fixtures/binlog/{$file}.hex", FILE_IGNORE_NEW_LINES);
        return array_map(static fn(string $hex) => $decoder->decode(hex2bin($hex)), $lines);
    }

    #[TestWith(['mysql80-crc32'])]
    #[TestWith(['mysql84-none'])]
    #[TestWith(['mysql84-gtid-crc32'])]
    public function testRealTransactions(string $file): void
    {
        $events = self::stream($file);
        $decoder = new SchemaDecoder(self::checkpoint());
        $transactions = iterator_to_array($decoder->transactions($events));
        self::assertCount(3, $transactions);
        foreach ([[2, 3], [4, 8], [9, 10]] as $i => [$start, $end]) {
            $tx = $transactions[$i];
            $id = $events[$start]->data;
            self::assertSame($id->gno ? "{$id->sid}:{$id->gno}" : null, $tx->getGtid());
            self::assertSame($events[$start]->nextPosition - strlen($events[$start]->raw), $tx->getStartPosition());
            self::assertSame($events[$end]->nextPosition, $tx->getEndPosition());
            self::assertSame($events[$end]->timestamp, $tx->getTimestamp());
            self::assertSame('binlog.000002', $tx->getBinlogFile());
            self::assertSame($i !== 1, $tx->isDdl());
            self::assertCount(1, $tx->getEvents());
        }
        [$create, $insert, $drop] = $transactions;
        self::assertSame($events[3]->data->ddlXid, $create->getXid());
        self::assertSame($events[8]->data->xid, $insert->getXid());
        $event = $insert->getEvents()[0];
        self::assertSame(EventType::INSERT, $event->getType());
        self::assertNull($event->getSql());
        self::assertSame(['id' => 1, 's' => 'abc'], $event->getAfter());
        self::assertSame(['id'], $event->getPrimaryKey());
        self::assertSame($create->getEvents()[0]->getSchemaChanges()[0]->afterSchema, $event->getSchema());
        self::assertSame($event->getSchema(), $drop->getEvents()[0]->getSchemaChanges()[0]->beforeSchema);
    }

    private static function query(string $sql, int $position): Event
    {
        $body = pack('VVCvv', 1, 0, 8, 0, 0) . "cdc_test\0" . $sql;
        return (new EventDecoder(Checksum::NONE))->decode(pack('VCVVVv', 1, 2, 1, 19 + strlen($body), $position, 0) . $body);
    }

    #[TestWith(['COMMIT', TransactionStatus::COMMITTED])]
    #[TestWith(['ROLLBACK', TransactionStatus::ROLLED_BACK])]
    public function testQueryBoundaryAndHeartbeat(string $sql, TransactionStatus $status): void
    {
        $events = self::stream();
        // 替换真实 XID 时保留源组声明的结束位置。
        $end = $events[8]->nextPosition;
        $stream = [...array_slice($events, 0, 8), $events[15], self::query($sql, $end)];
        $transactions = iterator_to_array((new SchemaDecoder(self::checkpoint()))->transactions($stream));
        self::assertCount(2, $transactions);
        self::assertCount(1, $transactions[1]->getEvents());
        self::assertSame($status, $transactions[1]->getStatus());
        self::assertSame(['id' => 1, 's' => 'abc'], $transactions[1]->getEvents()[0]->getAfter());
        self::assertNull($transactions[1]->getXid());
        self::assertSame($end, $transactions[1]->getEndPosition());
    }

    public static function interrupted(): Generator
    {
        yield '流提前结束' => [null];
        yield '遇到另一事务' => [9];
        yield '中途轮转' => [11];
        yield '重复开始' => [5];
    }

    #[DataProvider('interrupted')]
    public function testNoPartialDelivery(?int $index): void
    {
        $events = self::stream();
        $stream = array_slice($events, 0, 8);
        if ($index !== null) {
            $stream[] = $events[$index];
        }
        $seen = [];
        try {
            foreach ((new SchemaDecoder(self::checkpoint()))->transactions($stream) as $tx) {
                $seen[] = $tx->getEvents()[0]->getType();
            }
            self::fail('未提交的事务必须停止');
        } catch (BinlogException) {
            self::assertSame([EventType::DDL], $seen);
        }
    }

    public function testChainedRenameAndStalePositionAreAtomic(): void
    {
        $path = tempnam(sys_get_temp_dir(), 'cdc-check-');
        try {
            $store = new CheckpointStore($path);
            $initial = self::checkpoint();
            $store->initialize($initial);
            $events = [
                self::query('CREATE TABLE a (x INT PRIMARY KEY)', 300),
                self::query('CREATE TABLE b (y VARCHAR(10))', 500),
                self::query('RENAME TABLE a TO tmp, b TO a, tmp TO b', 700),
            ];
            $transactions = (new SchemaDecoder($initial))->transactions($events);
            $position = $initial->position;
            foreach ($transactions as $tx) {
                $before = $store->load();
                try {
                    $store->advance(new BinlogPosition($initial->file, 99, $tx->getServerUuid()),
                        FileProgress::fromTransaction($tx), $tx);
                    self::fail('旧消费者不应覆盖当前断点');
                } catch (CheckpointException) {
                    self::assertEquals($before, $store->load());
                }
                $store->advance(new BinlogPosition($initial->file, $position, $tx->getServerUuid()),
                    FileProgress::fromTransaction($tx), $tx);
                $position = $tx->getEndPosition();
            }
            self::assertCount(3, $tx->getEvents()[0]->getSchemaChanges());
            $repo = SchemaRepository::fromCheckpoint($store->load());
            self::assertSame(['y'], $repo->getTable('cdc_test', 'a')->getColumnNames());
            self::assertSame(['x'], $repo->getTable('cdc_test', 'b')->getPrimaryKey());
            self::assertFalse($repo->hasTable('cdc_test', 'tmp'));
            $store->clear();
            self::assertNull($store->load());
        } finally {
            unset($store);
            foreach (['', '-wal', '-shm'] as $suffix) {
                if (is_file($path . $suffix)) {
                    unlink($path . $suffix);
                }
            }
        }
    }
}
