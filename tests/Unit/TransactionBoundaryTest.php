<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use PHPUnit\Framework\Attributes\TestWith;

final class TransactionBoundaryTest extends SubscriptionTestCase
{
    private const HEAD = "\0" . '0123456789abcdef';

    #[TestWith(['map'])]
    #[TestWith(['row'])]
    #[TestWith(['rows_query'])]
    #[TestWith(['xa_commit'])]
    #[TestWith(['xa_ended'])]
    #[TestWith(['truncated'])]
    public function testAllReadersRejectInvalidOrder(string $case): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t(id INT)')], $this->store, null);
        $base = $this->store->load();
        $writes = $this->writes();
        foreach ([false, true] as $payload) {
            $this->position = $base->position;
            $head = $this->nextEvent(EventType::GTID, self::HEAD . pack('P', 1));
            $events = match ($case) {
                'map' => $this->insert('t', 1),
                'row' => [$this->nextEvent(EventType::WRITE_ROWS, pack('VvvvCCCV', 1, 0, 1, 2, 1, 1, 0, 1))],
                'rows_query' => [$this->nextEvent(EventType::ROWS_QUERY, "\0INSERT INTO t VALUES (1)")],
                'xa_commit' => [$this->query('BEGIN'), $this->query("XA COMMIT X'61',X'',1")],
                'xa_ended' => [$this->query("XA START X'61',X'',1"), $this->query("XA END X'61',X'',1"), ...$this->insert('t', 1)],
                'truncated' => [$this->query('BEGIN'), ...$this->insert('t', 1)],
            };
            if ($case !== 'truncated') {
                $events[] = $this->nextEvent(EventType::XID, pack('P', 1));
            }
            if ($payload) {
                $body = implode('', array_column($events, 'raw'));
                $this->position = $head->nextPosition;
                $header = "\2\3\xfc\xff\0\1\3\xfc" . pack('v', strlen($body)) . "\0";
                $events = [$this->nextEvent(EventType::TRANSACTION_PAYLOAD, $header . $body)];
            }
            array_unshift($events, $head);
            $decoder = new EventDecoder(Checksum::NONE);
            $schema = array_map(fn($e) => $decoder->decode($e->raw, DecodeMode::SCHEMA), $events);
            $rows = (new SchemaDecoder($base))->stream($events);
            foreach ([
                fn() => $this->session->subscribe($base, $events, $this->store, static fn() => self::fail()),
                fn() => $this->session->seek($base, $events, $this->store),
                fn() => $case === 'truncated' ? iterator_to_array($rows) : $rows->current(),
                fn() => SchemaVerifier::verifySchema($base, [], self::FILE, $this->position, $schema),
            ] as $run) {
                try {
                    $run();
                    self::fail('不完整或顺序错误的组必须停止');
                } catch (BinlogException | BootstrapException $error) {
                    self::assertMatchesRegularExpression('/活动事务|尚未结束|事务边界/', $error->getMessage());
                }
            }
            self::assertSame($writes, $this->writes());
            self::assertEquals($base, $this->store->load());
        }
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testLengthIsCheckedBeforeDelivery(bool $gtidMode): void
    {
        if ($gtidMode) {
            $this->initial = new Checkpoint('source', self::DATABASE, self::FILE, $this->position, [],
                $this->initial->schemaMetadata, 0, gtidSet: '', sourceAddress: ['host' => 'a', 'port' => 3306]);
            $this->store->initialize($this->initial, true);
        }
        $prefix = self::HEAD . pack('PCPP', 1, 2, 0, 1) . str_repeat("\0", 7);
        $calls = 0;
        foreach ([127, 129, 128] as $length) {
            $this->position = $this->initial->position;
            $events = [$this->nextEvent(EventType::GTID, $prefix . chr($length)),
                $this->query('CREATE TABLE t(id INT)')];
            self::assertSame(128, $this->position - $this->initial->position);
            try {
                $this->session->subscribe($this->initial, $events, $this->store, static function () use (&$calls): void {
                    ++$calls;
                });
                self::assertSame(128, $length);
            } catch (CheckpointException $error) {
                self::assertStringContainsString('物理长度', $error->getMessage());
                self::assertSame(0, $calls);
                self::assertEquals($this->initial, $this->store->load());
            }
        }
        self::assertSame(1, $calls);
        self::assertSame($this->position, $this->store->load()->position);
    }

    #[TestWith([EventType::ROTATE])]
    #[TestWith([EventType::STOP])]
    #[TestWith([EventType::GTID])]
    public function testOpenGroupCannotCrossFileOrGroupBoundary(EventType $type): void
    {
        $events = [$this->query('BEGIN'), $this->nextEvent($type, match ($type) {
            EventType::ROTATE => pack('P', 4) . 'log.2',
            EventType::STOP => '',
            EventType::GTID => self::HEAD . pack('P', 2),
        })];
        try {
            $this->consume($events);
            self::fail();
        } catch (BinlogException $error) {
            self::assertStringContainsString('尚未结束', $error->getMessage());
            self::assertSame([], $this->writes());
        }
    }

    public function testRowFragmentAndEarlyStopDoNotRequireATerminalEvent(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $decoder = new SchemaDecoder($this->store->load());
        $begin = $this->query('BEGIN');
        $fragment = $this->insert('t', 42);
        self::assertSame(['id' => 42], iterator_to_array($decoder->decode($fragment))[0]->after);
        $source = (static function () use ($begin, $fragment) {
            yield $begin;
            yield from $fragment;
            self::fail('调用者停止后不能继续读取事务尾部');
        })();
        self::assertSame(['id' => 42], $decoder->stream($source)->current()->after);
    }

    public function testSnapshotCannotCutAnOtherwiseCompleteGroup(): void
    {
        $events = [$this->query('BEGIN'), ...$this->insert('t', 1), $this->nextEvent(EventType::XID, pack('P', 1))];
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $this->initial->position, $events);
        $this->expectException(BootstrapException::class);
        $this->expectExceptionMessage('尚未结束');
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $events[1]->nextPosition, $events);
    }
}
