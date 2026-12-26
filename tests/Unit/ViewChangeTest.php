<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidBoundary;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\ViewChangeException;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use PHPUnit\Framework\Attributes\TestWith;

/** S186 至 S190、S368。按物理事件长度计算位置，心跳不推进位点。 */
final class ViewChangeTest extends SubscriptionTestCase
{
    private function group(array $types): array
    {
        $events = [];
        foreach ($types as $type) {
            if ($type === 'rows') {
                array_push($events, ...$this->insert('other_table', 1, 'other_db'));
                continue;
            }
            $events[] = match ($type) {
                'G' => $this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', 101)),
                'A' => $this->nextEvent(EventType::ANONYMOUS_GTID, str_repeat("\0", 25)),
                'H' => self::event(EventType::HEARTBEAT, self::FILE, $this->position),
                'XID' => $this->nextEvent(EventType::XID, pack('P', 1)),
                'V' => $this->nextEvent(EventType::VIEW_CHANGE, 'view'),
                'T' => $this->nextEvent(EventType::TRANSACTION_CONTEXT, 'context'),
                'I' => $this->nextEvent(EventType::IGNORABLE, ''),
                default => $this->query($type),
            };
        }
        return $events;
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testCompleteViewAndEmptyConfirmation(bool $beforeWindow): void
    {
        $events = $this->group(['G', 'H', 'BEGIN', 'H', 'V', 'H', 'COMMIT']);
        SchemaVerifier::verifySchema($this->initial, [], self::FILE,
            $beforeWindow ? $this->position : $this->initial->position, $events);
        self::assertSame([], iterator_to_array((new SchemaDecoder($this->initial))->stream($events)));
        self::assertEquals($this->initial, $this->store->load());
        $this->consume($events);
        self::assertSame([$this->position], $this->writes());
        self::assertSame('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:101', $this->store->load()->lastGtid);
    }

    #[TestWith([['G', 'V', 'COMMIT']])]
    #[TestWith([['BEGIN', 'V', 'COMMIT']])]
    #[TestWith([['A', 'BEGIN', 'V', 'COMMIT']])]
    #[TestWith([['G', 'BEGIN', 'V', 'V', 'COMMIT']])]
    #[TestWith([['G', 'BEGIN', 'rows', 'V', 'COMMIT']])]
    #[TestWith([['G', 'BEGIN', 'V', 'rows', 'COMMIT']])]
    #[TestWith([['G', 'BEGIN', 'V', 'CREATE TABLE t(id INT)', 'COMMIT']])]
    #[TestWith([['G', 'BEGIN', 'V', 'G']])]
    #[TestWith([['G', 'BEGIN', 'V', 'XID']])]
    #[TestWith([['G', 'BEGIN', 'V', 'ROLLBACK']])]
    #[TestWith([['G', 'BEGIN', 'V']])]
    public function testInvalidViewCannotBeAcknowledged(array $types): void
    {
        $events = $this->group($types);
        foreach ([
            fn() => $this->consume($events),
            fn() => $this->session->seek($this->initial, $events, $this->store),
            fn() => iterator_to_array((new SchemaDecoder($this->initial))->stream($events)),
        ] as $read) {
            try {
                $read();
                self::fail('异常视图组必须停止消费');
            } catch (BinlogException $error) {
                self::assertStringContainsString('VIEW_CHANGE', $error->getMessage());
            }
        }
        self::assertSame([], $this->writes());
        self::assertEquals($this->initial, $this->store->load());
        try {
            SchemaVerifier::verifySchema($this->initial, [], self::FILE, $this->initial->position, $events);
            self::fail('异常视图组不能用于发布快照');
        } catch (BootstrapException $error) {
            self::assertInstanceOf(ViewChangeException::class, $error->getPrevious());
            self::assertStringContainsString(self::FILE . ':', $error->getMessage());
        }
    }

    #[TestWith([['G', 'BEGIN', 'V', 'COMMIT', 'T']])]
    #[TestWith([['I']])]
    public function testWindowKeepsItsOwnControlEventPolicy(array $types): void
    {
        $events = $this->group($types);
        self::assertSame([], iterator_to_array((new SchemaDecoder($this->initial))->stream($events)));
        $this->expectException(BootstrapException::class);
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $this->initial->position, $events);
    }

    public function testFragmentAndPhysicalBoundaryDoNotRequireTheViewGrammar(): void
    {
        [$gtid, $view, $commit] = $this->group(['G', 'V', 'COMMIT']);
        self::assertSame([], iterator_to_array((new SchemaDecoder($this->initial))->decode([$view])));
        $boundary = new GtidBoundary(self::FILE, $gtid->startPosition(), $commit->nextPosition, null);
        self::assertFalse($boundary->isEnd($view));
        self::assertTrue($boundary->isEnd($commit));
    }

    public function testCannotSpanSnapshotBoundary(): void
    {
        $events = $this->group(['G', 'BEGIN', 'V', 'COMMIT']);
        $this->expectException(BootstrapException::class);
        $this->expectExceptionMessage('VIEW_CHANGE');
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $events[2]->nextPosition, $events);
    }
}
