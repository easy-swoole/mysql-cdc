<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Tests\Support\FileProgress;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionStatus;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class XaTest extends TestCase
{
    private string $path;

    protected function setUp(): void
    {
        $this->path = tempnam(sys_get_temp_dir(), 'xa-checkpoint-');
    }

    protected function tearDown(): void
    {
        foreach (['', '-wal', '-shm'] as $suffix) {
            if (is_file($this->path . $suffix)) {
                unlink($this->path . $suffix);
            }
        }
    }

    private static function stream(string $file = 'xa84-tagged'): array
    {
        $decoder = new EventDecoder($file === 'xa84-tagged' ? Checksum::NONE : Checksum::CRC32);
        $lines = file(__DIR__ . "/../fixtures/binlog/{$file}.hex", FILE_IGNORE_NEW_LINES);
        return array_map(static fn(string $hex) => $decoder->decode(hex2bin($hex)), $lines);
    }

    private static function initial(array $events): Checkpoint
    {
        $rotate = $events[0]->data;
        return new Checkpoint('source', 'cdc_test', $rotate->file, $rotate->position, [],
            ['collation' => 'utf8mb4_0900_ai_ci', 'tables' => []], 0);
    }

    #[TestWith(['xa80-anonymous'])]
    #[TestWith(['xa84-tagged'])]
    #[TestWith(['xa84-tagged-crc32'])]
    public function testRestorePendingAcrossFiles(string $file): void
    {
        $events = self::stream($file);
        $initial = self::initial($events);
        $store = new CheckpointStore($this->path);
        $store->initialize($initial);
        $gtid = $events[6]->data;
        if ($file !== 'xa80-anonymous') {
            self::assertSame($events[2]->data->sid, $gtid->sid);
            self::assertSame('order_1', $gtid->tag);
            self::assertSame(1, $gtid->gno);
            self::assertSame(2, $gtid->lastCommitted);
            self::assertSame(3, $gtid->sequenceNumber);
        }
        self::assertFalse($events[11]->data->onePhase);
        self::assertTrue($events[17]->data->onePhase);
        $phases = [];
        foreach ((new SchemaDecoder($initial))->transactions(array_slice($events, 0, 29)) as $tx) {
            $old = $store->load();
            $phases[] = $tx->xaPhase;
            if ($tx->xaPhase === XaPhase::PREPARE) {
                self::assertFalse($tx->isCommitted());
                self::assertFalse($tx->isRolledBack());
                $prepared[$tx->getXaId()] = $tx;
            } else {
                self::assertTrue($tx->isCommitted());
            }
            $store->advance(new BinlogPosition($old->file, $old->position, $tx->getServerUuid()),
                FileProgress::fromTransaction($tx), $tx);
        }
        self::assertSame([null, null, XaPhase::PREPARE, XaPhase::ONE_PHASE, XaPhase::PREPARE, null], $phases);
        $store = new CheckpointStore($this->path);
        $checkpoint = $store->load();
        self::assertSame($events[28]->nextPosition, $checkpoint->position);
        $tail = iterator_to_array((new SchemaDecoder($checkpoint))->transactions(array_slice($events, 29)));
        [$rollback, $commit] = $tail;
        self::assertSame(XaPhase::ROLLBACK, $rollback->xaPhase);
        $rollback = $store->restoreXa($rollback, new EventBuffer(new BufferOptions()));
        self::assertTrue($rollback->isRolledBack());
        self::assertFalse($rollback->isCommitted());
        $branch = $prepared[$rollback->getXaId()];
        self::assertSame($branch->getGtid(), $rollback->getPrepareGtid());
        self::assertEquals($branch->getEvents(), $rollback->getEvents());
        $store->advance(new BinlogPosition($checkpoint->file, $checkpoint->position, $rollback->getServerUuid()),
            FileProgress::fromTransaction($rollback), $rollback);
        $restored = $store->restoreXa($commit, new EventBuffer(new BufferOptions()));
        self::assertSame("X'00ab',X'cdff',456", $restored->getXaId());
        self::assertSame($events[35]->nextPosition - strlen($events[35]->raw), $restored->getStartPosition());
        self::assertSame($events[36]->nextPosition, $restored->getEndPosition());
        $terminal = $events[35]->data;
        self::assertNotNull($terminal->originalCommitTimestamp);
        self::assertNotSame($gtid->originalCommitTimestamp, $terminal->originalCommitTimestamp);
        self::assertSame($terminal->originalCommitTimestamp, $restored->getOriginalCommitTimestamp());
        self::assertSame($terminal->immediateCommitTimestamp, $restored->getImmediateCommitTimestamp());
        self::assertSame($terminal->lastCommitted, $restored->getLastCommitted());
        self::assertSame($terminal->sequenceNumber, $restored->getSequenceNumber());
        self::assertSame(strlen($events[35]->raw) + strlen($events[36]->raw), $restored->getBinlogBytes());
        self::assertSame($gtid->tag ? "{$gtid->sid}:order_1:1" : null, $restored->getPrepareGtid());
        self::assertSame($gtid->tag ? "{$gtid->sid}:order_1:6" : null, $restored->getGtid());
        self::assertSame(['id' => 0, 'value' => "\x01\xff"], $restored->getEvents()[0]->getAfter());
        self::assertNull($restored->getEvents()[0]->getSql());
        $store->advance(new BinlogPosition($rollback->getBinlogFile(), $rollback->getEndPosition(), $restored->getServerUuid()),
            FileProgress::fromTransaction($restored), $restored);
        $this->expectException(CheckpointException::class);
        $store->restoreXa($commit, new EventBuffer(new BufferOptions()));
    }

    #[TestWith(['xa80-anonymous'])]
    #[TestWith(['xa84-tagged'])]
    #[TestWith(['xa84-tagged-crc32'])]
    public function testDeliveryOrderAcrossRestartAndRotation(string $file): void
    {
        $events = self::stream($file);
        $store = new CheckpointStore($this->path);
        $store->initialize(self::initial($events));
        $seen = [];
        $deliver = static function (Transaction $tx) use (&$seen): void {
            if (!$tx->isDdl()) {
                $seen[] = [$tx->getEvents()[0]->getAfter()['id'], $tx->getStatus()];
            }
        };
        (new SubscriptionSession())->subscribe($store->load(), array_slice($events, 0, 29), $store,
            new SubscriptionOptions($deliver));
        self::assertCount(2, $store->pendingXa());
        $store->close();
        (new SubscriptionSession())->subscribe($store->load(), array_slice($events, 29), $store,
            new SubscriptionOptions($deliver));
        self::assertSame([
            [1, TransactionStatus::COMMITTED], [9, TransactionStatus::COMMITTED],
            [2, TransactionStatus::ROLLED_BACK], [0, TransactionStatus::COMMITTED],
        ], $seen);
        self::assertSame([], $store->pendingXa());
        self::assertSame($events[38]->nextPosition, $store->load()->position);
    }

    public function testMaximumTaggedTransactionNumber(): void
    {
        $hex = trim(file_get_contents(__DIR__ . '/../fixtures/binlog/gtid84-max.hex'));
        $gtid = (new EventDecoder(Checksum::NONE))->decode(hex2bin($hex))->data;
        self::assertSame(9223372036854775806, $gtid->gno);
        self::assertSame('max_' . str_repeat('q', 28), $gtid->tag);
    }

    public function testCorruptPendingCannotAdvanceAndResetClearsIt(): void
    {
        $events = self::stream();
        $initial = self::initial($events);
        $store = new CheckpointStore($this->path);
        $store->initialize($initial);
        $transactions = iterator_to_array((new SchemaDecoder($initial))->transactions($events));
        $prepare = $transactions[2];
        $store->advance(new BinlogPosition($initial->file, $initial->position, $prepare->getServerUuid()),
            FileProgress::fromTransaction($prepare), $prepare);
        $db = new PDO('sqlite:' . $this->path);
        $db->exec("UPDATE cdc_xa_transaction SET payload = X'11'");
        try {
            $store->restoreXa($transactions[7], new EventBuffer(new BufferOptions()));
            self::fail('损坏的 XA 记录不能继续交付');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::INVALID_XA, $error->reason);
        }
        self::assertSame($prepare->getEndPosition(), $store->load()->position);
        $store->initialize($initial, true);
        self::assertSame(0, $db->query('SELECT COUNT(*) FROM cdc_xa_transaction')->fetchColumn());
        $store->advance(new BinlogPosition($initial->file, $initial->position, $prepare->getServerUuid()),
            FileProgress::fromTransaction($prepare), $prepare);
        $store->clear();
        self::assertSame([], $store->pendingXa());
        self::assertNull($store->load());
    }

    #[TestWith([6, 1, false])]
    #[TestWith([7, 1, true])]
    #[TestWith([7, 0, false])]
    public function testValidDigestCannotHideInvalidPayload(int $version, int $count, bool $corruptBody): void
    {
        $events = self::stream();
        $initial = self::initial($events);
        $store = new CheckpointStore($this->path);
        self::assertSame([], $store->pendingXa());
        $store->initialize($initial);
        $transactions = iterator_to_array((new SchemaDecoder($initial))->transactions($events));
        $prepare = $transactions[2];
        $store->advance(new BinlogPosition($initial->file, $initial->position, $prepare->getServerUuid()),
            FileProgress::fromTransaction($prepare), $prepare);
        $db = new PDO('sqlite:' . $this->path);
        $block = $db->query('SELECT payload FROM cdc_xa_chunk')->fetchColumn();
        if ($corruptBody) {
            $block = hash('sha256', 'garbage', true) . 'garbage';
            $update = $db->prepare('UPDATE cdc_xa_chunk SET payload = ?');
            $update->bindValue(1, $block, PDO::PARAM_LOB);
            $update->execute();
        }
        $header = pack('CNNNP', $version, $prepare->getTimestamp(), $count, 1, 53 + strlen($block));
        $identity = serialize([$prepare->getXaId(), $prepare->getGtid(), $prepare->getBinlogFile(),
            $prepare->getStartPosition(), $prepare->getEndPosition()]);
        $digest = hash('sha256', $identity . $block . $header, true);
        $update = $db->prepare('UPDATE cdc_xa_transaction SET payload = ?');
        $update->bindValue(1, $header . $digest, PDO::PARAM_LOB);
        $update->execute();
        try {
            $store->restoreXa($transactions[7], new EventBuffer(new BufferOptions()));
            self::fail('未知版本、行数错误或无法解包的 XA 不得交付');
        } catch (CheckpointException $error) {
            self::assertSame(CheckpointError::INVALID_XA, $error->reason);
        }
        self::assertSame($prepare->getEndPosition(), $store->load()->position);
    }

    #[TestWith([6, 19, 4])]
    #[TestWith([6, 20, 0])]
    #[TestWith([6, 21, 26])]
    #[TestWith([11, 19, 2])]
    #[TestWith([11, 24, 65])]
    #[TestWith([11, 28, 0])]
    public function testInvalidEncodingFails(int $index, int $offset, int $byte): void
    {
        $raw = self::stream()[$index]->raw;
        $raw[$offset] = chr($byte);
        $this->expectException(BinlogException::class);
        (new EventDecoder(Checksum::NONE))->decode($raw);
    }

    #[TestWith([10, 16])]
    #[TestWith([11, 17])]
    public function testBranchMismatchCannotBePrepared(int $index, int $other): void
    {
        $events = self::stream();
        $events[$index] = $events[$other];
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('不匹配');
        iterator_to_array((new SchemaDecoder(self::initial($events)))->transactions($events));
    }
}
