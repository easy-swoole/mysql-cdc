<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\TableFilter;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\TransactionLimitException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;

final class TableFilterTest extends SubscriptionTestCase
{
    public function testPatternsShareExactNamePrecedenceAndExcludeOnlyDefaults(): void
    {
        $config = new Config(['tables' => ['users'], 'tablePatterns' => ['/^orders_[0-9]{6}$/'],
            'excludeTablePatterns' => ['/^orders_2024/'], 'excludeTables' => ['orders_202602']]);
        $filter = TableFilter::fromConfig($config);
        self::assertTrue($filter->accepts('users'));
        self::assertTrue($filter->accepts('orders_202601'));
        foreach (['orders_202602', 'orders_202412', 'orders_1', 'xorders_202601'] as $name) {
            self::assertFalse($filter->accepts($name));
        }
        $config->setTablePatterns([]);
        $config->setTables([]);
        $config->setExcludeTablePatterns(['/^tmp_/']);
        self::assertTrue(TableFilter::fromConfig($config)->accepts('anything'));
        self::assertFalse(TableFilter::fromConfig($config)->accepts('tmp_u'));
        $this->expectException(\InvalidArgumentException::class);
        new Config(['tablePatterns' => ['/[invalid/']]);
    }

    public function testPatternRuntimeFailureCannotSilentlySkip(): void
    {
        $this->expectException(BinlogException::class);
        (new TableFilter(patterns: ['/^./u']))->accepts("\xff");
    }

    private function tables(): Checkpoint
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)'),
            $this->query('CREATE TABLE u (id INT)'), $this->query('CREATE TABLE tt (id INT)')], $this->store);
        return $this->store->load();
    }

    public function testOnlySelectedRowsAreDecodedAndCounted(): void
    {
        $base = $this->tables();
        $input = [$this->query('BEGIN'), ...$this->insert('t', 1), ...$this->insert('u', 2),
            ...$this->insert('tt', 3), $this->query('ROLLBACK')];
        $policy = new Config(['tables' => ['t', 'u'], 'excludeTables' => ['u'], 'maxTransactionEvents' => 1]);
        $rows = iterator_to_array((new SchemaDecoder($base, filter: new TableFilter(tables: ['t', 'u'], excludeTables: ['u'])))->decode($input));
        self::assertCount(1, $rows);
        self::assertSame(['id' => 1], $rows[0]->after);
        self::assertCount(3, iterator_to_array((new SchemaDecoder($base))->decode($input)));
        $policy->setMaxTransactionBytes($this->position - $base->position - 1);
        try {
            SubscriptionSession::fromConfig($policy)->subscribe($base, $input, $this->store);
            self::fail();
        } catch (TransactionLimitException $error) {
            self::assertSame('maxTransactionBytes', $error->limitName);
            self::assertEquals($base, $this->store->load());
        }
        $policy->setMaxTransactionBytes(0);
        $input = [...$input, $this->query('BEGIN'), ...$this->insert('u', 4), $this->query('COMMIT')];
        $seen = [];
        SubscriptionSession::fromConfig($policy)->subscribe($base, $input, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                self::assertTrue($tx->isRolledBack());
                self::assertCount(1, $tx->getEvents());
                $seen[] = $tx->getEvents()[0]->getTable();
            }));
        self::assertSame(['t'], $seen);
        self::assertSame($this->position, $this->store->load()->position);
    }

    #[TestWith([0, 0])]
    #[TestWith([1, 1])]
    public function testCasePolicy(int $mode, int $count): void
    {
        $base = $this->tables();
        $checkpoint = new Checkpoint('source', 'test', self::FILE, $base->position, $base->tables,
            $base->schemaMetadata, $mode);
        $decoder = new SchemaDecoder($checkpoint, filter: new TableFilter(tables: ['T']));
        self::assertCount($count, iterator_to_array($decoder->decode($this->insert('t', 1))));
    }

    public function testRenameIntoAndOutOfScope(): void
    {
        $input = [$this->query('CREATE TABLE u (id INT)'), $this->query('ALTER TABLE u RENAME COLUMN id TO n'),
            $this->query('RENAME TABLE u TO t'), $this->query('BEGIN'), ...$this->insert('t', 7),
            $this->query('COMMIT'), $this->query('RENAME TABLE t TO u'),
            $this->query('BEGIN'), ...$this->insert('u', 8), $this->query('COMMIT')];
        $seen = [];
        (SubscriptionSession::fromConfig(new Config(['tablePatterns' => ['/^t$/']])))->subscribe($this->initial, $input, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->isDdl() ? 'ddl' : $tx->getEvents()[0]->getAfter();
            }));
        self::assertSame(['ddl', 'ddl', 'ddl', ['n' => 7], 'ddl'], $seen);
        self::assertArrayHasKey('u', $this->store->load()->tables);
    }

    public function testUnknownMapStillFails(): void
    {
        $decoder = new SchemaDecoder($this->tables(), filter: new TableFilter(excludeTables: ['t']));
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
            $input[] = $this->xaPrepare($id);
        }
        (new SubscriptionSession(filter: new TableFilter(patterns: ['/^t$/'])))->subscribe($base, $input, $this->store,
            new SubscriptionOptions(static fn() => self::fail()));
        self::assertSame([1, 0], array_column($this->store->pendingXa(), 'event_count'));
        $this->store->close();
        $seen = [];
        (new SubscriptionSession(filter: new TableFilter(tables: ['u'])))->subscribe($this->store->load(),
            [$this->query("XA COMMIT X'61',X'',1"), $this->query("XA ROLLBACK X'62',X'',1")], $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->getEvents()[0]->getTable();
            }, static fn() => self::fail()));
        self::assertSame(['t'], $seen);
        self::assertSame([], $this->store->pendingXa());
    }
}
