<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionMonitor;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;

final class TransactionMetadataTest extends SubscriptionTestCase
{
    private function header(int $immediate, ?int $original = null, bool $anonymous = false): Event
    {
        $type = $anonymous ? EventType::ANONYMOUS_GTID : EventType::GTID;
        $body = "\0" . str_repeat("\xaa", 16) . pack('PCPP', $anonymous ? 0 : 7, 2, 0, 8);
        $body .= substr(pack('P', $immediate | ($original === null ? 0 : 1 << 55)), 0, 7);
        if ($original !== null) {
            $body .= substr(pack('P', $original), 0, 7);
        }
        return $this->nextEvent($type, $body);
    }

    private function transaction(Event $header): Transaction
    {
        $end = $this->query();
        [$tx] = iterator_to_array((new SchemaDecoder($this->initial))->transactions([$header, $end]));
        self::assertSame(strlen($header->raw) + strlen($end->raw), $tx->getBinlogBytes());
        self::assertSame(123, $tx->getTimestamp());
        return $tx;
    }

    public function testEarlierTimestampDoesNotReorderOrBlockConfirmation(): void
    {
        $events = [
            $this->header(36_001_000_000, anonymous: true), $this->query('CREATE TABLE t (id INT)'),
            $this->header(35_998_000_000, anonymous: true), $this->query('ALTER TABLE t ADD n INT'),
        ];
        $seen = [];
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->getOriginalCommitTimestamp();
            }));
        self::assertSame([36_001_000_000, 35_998_000_000], $seen);
        $saved = $this->store->load();
        self::assertSame($this->position, $saved->position);
        self::assertSame(['id', 'n'], array_column($saved->tables['t'], 'COLUMN_NAME'));
    }

    public function testSingleDoubleAndAbsentTimes(): void
    {
        $time = 1_700_000_000_123_456;
        foreach ([false, true] as $anonymous) {
            $event = $anonymous ? $this->header($time + 909, $time, true) : $this->header($time);
            $extended = self::event($event->type, substr($event->raw, Event::HEADER_LENGTH) . "\xfc\x00\x02", 0);
            self::assertSame(512, $extended->data->transactionLength());
            self::assertNull($event->data->transactionLength());
            $tx = $this->transaction($event);
            self::assertSame($time, $tx->getOriginalCommitTimestamp());
            self::assertSame($anonymous ? $time + 909 : $time, $tx->getImmediateCommitTimestamp());
            self::assertSame($anonymous ? null : $event->data->identifier(), $tx->getGtid());
            self::assertSame(0, $tx->getLastCommitted());
            self::assertSame(8, $tx->getSequenceNumber());
        }
        $groups = (new SchemaDecoder($this->initial))->transactions([
            $this->header($time), $this->query(), $this->query(),
            $this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', 8)), $this->query(),
        ]);
        [$first, $bare, $old] = iterator_to_array($groups);
        self::assertSame($time, $first->getOriginalCommitTimestamp());
        self::assertNull($bare->getGtid());
        self::assertNotNull($old->getGtid());
        foreach ([$bare, $old] as $tx) {
            self::assertNull($tx->getLastCommitted());
            self::assertNull($tx->getSequenceNumber());
            self::assertNull($tx->getOriginalCommitTimestamp());
            self::assertNull($tx->getImmediateCommitTimestamp());
        }
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testTaggedClockAndOptionalOriginal(bool $separate): void
    {
        // 单字节变长整数。字段 6、7 是无符号微秒，字段 4、5 是 ZigZag 逻辑时钟。
        $fields = "\0\0\2" . str_repeat("\x22", 16) . "\4\x1c\6\x08Blue"
            . "\x08\x08\x0a\x0c\x0c\x78" . ($separate ? "\x0e\x52" : '') . "\x10\x70\x12\0";
        // 组头长度加默认 DROP TABLE other.t 查询事件长度。
        $length = Event::HEADER_LENGTH + 3 + strlen($fields) + 37 + strlen('DROP TABLE other.t');
        $fields = substr_replace($fields, chr($length * 2), -3, 1);
        $header = $this->nextEvent(EventType::GTID_TAGGED, "\2" . chr((strlen($fields) + 3) * 2) . "\0" . $fields);
        $tx = $this->transaction($header);
        self::assertStringEndsWith(':blue:7', $tx->getGtid());
        self::assertSame($tx->getBinlogBytes(), $header->data->transactionLength());
        self::assertSame(60, $tx->getImmediateCommitTimestamp());
        self::assertSame($separate ? 41 : 60, $tx->getOriginalCommitTimestamp());
        self::assertSame(2, $tx->getLastCommitted());
        self::assertSame(3, $tx->getSequenceNumber());
    }

    public function testTruncatedOriginalTimestampFails(): void
    {
        $body = substr($this->header(11, 10)->raw, Event::HEADER_LENGTH, -1);
        $this->expectException(BinlogException::class);
        $this->nextEvent(EventType::GTID, $body);
    }

    public function testLagIsSignedAndFrozenUntilNextCompleteGroup(): void
    {
        $tx = $this->transaction($this->header(11_000_000, 10_000_000));
        $monitor = new SubscriptionMonitor();
        $monitor->processed($tx, 12_345_678);
        $first = $monitor->snapshot();
        self::assertSame(123, $first->getLastSourceTimestamp());
        self::assertSame(12, $first->getLastTransactionTime());
        self::assertSame(10_000_000, $first->getLastCommitTimestamp());
        self::assertSame(2_345_678, $first->getLastTransactionLag());
        $monitor->receivedHeartbeat();
        self::assertSame(2_345_678, $monitor->snapshot()->getLastTransactionLag());
        $monitor->processed($tx, 9_999_950);
        self::assertSame(-50, $monitor->snapshot()->getLastTransactionLag());
        foreach ([0, 11_000_000] as $immediate) {
            $monitor->processed($this->transaction($this->header($immediate, 0)), 13_000_000);
            self::assertNull($monitor->snapshot()->getLastCommitTimestamp());
            self::assertNull($monitor->snapshot()->getLastTransactionLag());
        }
        self::assertSame(2_345_678, $first->getLastTransactionLag());
    }

    public function testPreparedRowsKeepTerminalIdentityAndClocks(): void
    {
        $xid = "X'61',X'',1";
        $events = [$this->query('CREATE TABLE t (id INT)'), $this->header(200, 100),
            $this->query("XA START {$xid}"), ...$this->insert('t', 7), $this->query("XA END {$xid}"),
            $this->xaPrepare('a')];
        $this->session->subscribe($this->initial, $events, $this->store);
        $start = $this->store->load();
        $body = "\0" . str_repeat("\xbb", 16) . pack('PCPP', 9, 2, 8, 10)
            . substr(pack('P', (1 << 55) | 400), 0, 7) . substr(pack('P', 300), 0, 7);
        $header = $this->nextEvent(EventType::GTID, $body);
        $end = $this->query("XA COMMIT {$xid}");
        $seen = [];
        $this->session->subscribe($start, [$header, $end], $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen) { $seen[] = $tx; }));
        self::assertCount(1, $seen);
        $tx = $seen[0];
        self::assertSame($events[1]->data->identifier(), $tx->getPrepareGtid());
        self::assertSame($header->data->identifier(), $tx->getGtid());
        self::assertSame([$start->position, $end->nextPosition], [$tx->getStartPosition(), $tx->getEndPosition()]);
        self::assertSame(strlen($header->raw) + strlen($end->raw), $tx->getBinlogBytes());
        self::assertSame([300, 400, 8, 10], [$tx->getOriginalCommitTimestamp(), $tx->getImmediateCommitTimestamp(),
            $tx->getLastCommitted(), $tx->getSequenceNumber()]);
        self::assertSame(7, $tx->getEvents()[0]->getAfter()['id']);
    }
}
