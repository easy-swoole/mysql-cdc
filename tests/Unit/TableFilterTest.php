<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\TransactionLimitException;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;

final class TableFilterTest extends SubscriptionTestCase
{
    private function tables(): Checkpoint
    {
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT)'),
            $this->query('CREATE TABLE u (id INT)'), $this->query('CREATE TABLE tt (id INT)')], $this->store, null);
        return $this->store->load();
    }

    public function testOnlySelectedRowsAreDecodedAndCounted(): void
    {
        $base = $this->tables();
        $input = [$this->query('BEGIN'), ...$this->insert('t', 1), ...$this->insert('u', 2),
            ...$this->insert('tt', 3), $this->query('ROLLBACK')];
        $policy = new Config(['tables' => ['t', 'u'], 'excludeTables' => ['u'], 'maxTransactionEvents' => 1]);
        $rows = iterator_to_array((new SchemaDecoder($base, tables: ['t', 'u'], excludeTables: ['u']))->decode($input));
        self::assertCount(1, $rows);
        self::assertSame(['id' => 1], $rows[0]->after);
        self::assertCount(3, iterator_to_array((new SchemaDecoder($base))->decode($input)));
        $policy->setMaxTransactionBytes($this->position - $base->position - 1);
        try {
            SubscriptionSession::fromConfig($policy)->run($base, $input, $this->store, null);
            self::fail();
        } catch (TransactionLimitException $error) {
            self::assertSame('maxTransactionBytes', $error->limitName);
            self::assertEquals($base, $this->store->load());
        }
        $policy->setMaxTransactionBytes(0);
        $input = [...$input, $this->query('BEGIN'), ...$this->insert('u', 4), $this->query('COMMIT')];
        $seen = [];
        SubscriptionSession::fromConfig($policy)->run($base, $input, $this->store,
            static function (Transaction $tx) use (&$seen): void {
                self::assertTrue($tx->isRolledBack());
                self::assertCount(1, $tx->getEvents());
                $seen[] = $tx->getEvents()[0]->getTable();
            });
        self::assertSame(['t'], $seen);
        self::assertSame($this->position, $this->store->load()->position);
    }

    #[TestWith([0, 0])]
    #[TestWith([1, 1])]
    public function testCasePolicy(int $mode, int $count): void
    {
        $base = $this->tables();
        $checkpoint = new Checkpoint('source', 'test', self::FILE, $base->position, $base->tables,
            $base->schemaMetadata, $mode, historyDigest: $base->historyDigest);
        $decoder = new SchemaDecoder($checkpoint, tables: ['T']);
        self::assertCount($count, iterator_to_array($decoder->decode($this->insert('t', 1))));
    }

    public function testRenameIntoAndOutOfScope(): void
    {
        $input = [$this->query('CREATE TABLE u (id INT)'), $this->query('ALTER TABLE u RENAME COLUMN id TO n'),
            $this->query('RENAME TABLE u TO t'), $this->query('BEGIN'), ...$this->insert('t', 7),
            $this->query('COMMIT'), $this->query('RENAME TABLE t TO u'),
            $this->query('BEGIN'), ...$this->insert('u', 8), $this->query('COMMIT')];
        $seen = [];
        (new SubscriptionSession(tables: ['t']))->run($this->initial, $input, $this->store,
            static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->isDdl() ? 'ddl' : $tx->getEvents()[0]->getAfter();
            });
        self::assertSame(['ddl', 'ddl', 'ddl', ['n' => 7], 'ddl'], $seen);
        self::assertArrayHasKey('u', $this->store->load()->tables);
    }

    public function testUnknownMapStillFails(): void
    {
        $decoder = new SchemaDecoder($this->tables(), excludeTables: ['t']);
        $this->expectException(BinlogException::class);
        iterator_to_array($decoder->decode([$this->insert('t', 1)[1]]));
    }

    public function testPreparedRowsBelongToOldFilter(): void
    {
        $base = $this->tables();
        $input = [];
        foreach (['a', 'b'] as $id) {
            $xid = "X'" . bin2hex($id) . "',X'',1";
            $input[] = $this->query('XA START ' . $xid);
            if ($id === 'a') {
                array_push($input, ...$this->insert('t', 1));
            }
            array_push($input, ...$this->insert('u', 2));
            $input[] = $this->query('XA END ' . $xid);
            $input[] = $this->nextEvent(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . $id);
        }
        (new SubscriptionSession(tables: ['t']))->run($base, $input, $this->store, static fn() => self::fail());
        self::assertSame([1, 0], array_column($this->store->pendingXa(), 'event_count'));
        $this->store->close();
        $seen = [];
        (new SubscriptionSession(tables: ['u']))->run($this->store->load(),
            [$this->query("XA COMMIT X'61',X'',1"), $this->query("XA ROLLBACK X'62',X'',1")], $this->store,
            static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->getEvents()[0]->getTable();
            }, static fn() => self::fail());
        self::assertSame(['t'], $seen);
        self::assertSame([], $this->store->pendingXa());
    }
}
