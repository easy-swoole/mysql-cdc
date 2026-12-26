<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\TableFilter;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventCodec;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\EventCollection;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\TransactionBufferException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;

final class StatementContextTest extends SubscriptionTestCase
{
    private Checkpoint $base;

    protected function setUp(): void
    {
        parent::setUp();
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT PRIMARY KEY)')], $this->store);
        $this->base = $this->store->load();
    }

    private function map(int $id = 1, string $table = 't'): Event
    {
        return $this->nextEvent(EventType::TABLE_MAP, pack('Vvv', $id, 0, 1)
            . "\4test\0\1" . $table . "\0\1\3\0\1");
    }

    private function rows(int $first, int $count, bool $end = true, int $table = 1): Event
    {
        $body = pack('VvvvCC', $table, 0, (int) $end, 2, 1, 1);
        for ($i = 0; $i < $count; ++$i) {
            $body .= pack('CV', 0, $first + $i);
        }
        return $this->nextEvent(EventType::WRITE_ROWS, $body);
    }

    private function collect(array $input, int $budget): EventCollection
    {
        $session = new SubscriptionSession(filter: new TableFilter(['t']), buffer: new BufferOptions($budget));
        $result = null;
        $session->subscribe($this->base, $input, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$result) {
                self::assertNull($result);
                $result = $tx->getEvents();
            }));
        return $result;
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testFilteredLastRowEndsBothSqlAndMaps(bool $remap): void
    {
        $input = [$this->query('BEGIN'), $this->nextEvent(EventType::ROWS_QUERY, "\0A"),
            $this->map(), $this->map(2, 'u'), $this->rows(1, 1, false), $this->rows(2, 1, false),
            $this->rows(3, 1, true, 2)];
        if ($remap) {
            $input[] = $this->map();
        } else {
            $this->expectException(BinlogException::class);
            $this->expectExceptionMessage('缺少表 ID');
        }
        $rows = $this->collect([...$input, $this->rows(4, 1), $this->query('COMMIT')], 1);
        self::assertCount(3, $rows);
        self::assertSame(['A', 'A', null], [$rows[0]->getSql(), $rows[1]->getSql(), $rows[2]->getSql()]);
        self::assertSame(['id' => 4], $rows[2]->getAfter());
    }

    private function statement(string $sql, int $n): array
    {
        return [$this->nextEvent(EventType::ROWS_QUERY, "\0" . $sql), $this->map(),
            $this->rows(0, 1, false), $this->rows(1, $n - 1)];
    }

    #[TestWith([100, 16384])]
    #[TestWith([100, BufferOptions::DEFAULT_BYTES])]
    #[TestWith([5000, 16384])]
    #[TestWith([5000, BufferOptions::DEFAULT_BYTES])]
    public function testLongSqlStoredOnceAndColdReverseRead(int $n, int $budget): void
    {
        $sql = str_repeat('q', 300 * 1024);
        $rows = $this->collect([$this->query('BEGIN'), ...$this->statement($sql, $n), $this->query('COMMIT')], $budget);
        self::assertSame($budget === 16384, $rows->isFileBacked());
        $copies = 0;
        foreach ($rows->blocks() as $block) {
            $copies += substr_count($block, $sql);
        }
        self::assertSame(1, $copies);
        $reverse = $rows->reverse();
        self::assertSame($sql, $reverse->current()->getSql());
        foreach ([0, $n - 1, intdiv($n, 2)] as $i) {
            self::assertSame($sql, $rows[$i]->getSql());
            self::assertSame($i, $rows[$i]->getAfter()['id']);
        }
        $count = 0;
        foreach ($rows as $i => $row) {
            if ($row->getAfter()['id'] !== $i || $reverse->current()->getAfter()['id'] !== $n - $i - 1
                || $row->getSql() !== $sql || $reverse->current()->getSql() !== $sql) {
                self::fail("来源或顺序错误，行 {$i}");
            }
            $reverse->next();
            ++$count;
        }
        self::assertSame($n, $count);
    }

    public function testIdenticalStatementsHaveSeparateBudgets(): void
    {
        $sql = str_repeat('s', 8192);
        $rows = $this->collect([$this->query('BEGIN'), ...$this->statement($sql, 2),
            ...$this->statement($sql, 2), $this->query('COMMIT')], 16000);
        self::assertTrue($rows->isFileBacked());
        self::assertSame(2, substr_count(implode('', iterator_to_array($rows->blocks())), $sql));
    }

    public function testColdReadChecksOriginBlock(): void
    {
        $rows = $this->collect([$this->query('BEGIN'), ...$this->statement('source', 4), $this->query('COMMIT')], 1);
        $file = (new \ReflectionProperty($rows, 'events'))->getValue($rows);
        $handle = (new \ReflectionProperty($file, 'handle'))->getValue($file);
        fseek($handle, 16);
        $byte = fread($handle, 1);
        fseek($handle, 16);
        fwrite($handle, $byte ^ "\xff");
        $this->expectException(TransactionBufferException::class);
        $rows[3];
    }

    #[TestWith([1])]
    #[TestWith([307700])]
    #[TestWith([BufferOptions::DEFAULT_BYTES])]
    public function testXaRestoresContinuationEvenWhenSpillingMidStatement(int $budget): void
    {
        $sql = str_repeat('x', 307200);
        $xid = "X'61',X'',1";
        $events = [$this->query("XA START {$xid}"), ...$this->statement($sql, 100),
            $this->query("XA END {$xid}"), $this->xaPrepare('a')];
        (new SubscriptionSession(buffer: new BufferOptions(1)))->subscribe($this->base, $events, $this->store);
        $this->store->close();
        $info = $this->store->pendingXa()[0];
        self::assertSame(100, (new \PDO('sqlite:' . $this->store->path))
            ->query('SELECT COUNT(*) FROM cdc_xa_chunk')->fetchColumn());
        self::assertLessThan(420000, $info['payload_bytes']);
        $this->base = $this->store->load();
        $rows = $this->collect([$this->query("XA COMMIT {$xid}")], $budget);
        self::assertSame([], $this->store->pendingXa());
        self::assertSame($budget !== BufferOptions::DEFAULT_BYTES, $rows->isFileBacked());
        self::assertSame($sql, $rows[99]->getSql());
        self::assertSame($sql, $rows[0]->getSql());
        self::assertSame(99, $rows->reverse()->current()->getAfter()['id']);
        self::assertSame(1, substr_count(implode('', iterator_to_array($rows->blocks())), $sql));
    }

    public function testBlockMayContinueOneStatementAndStartAnother(): void
    {
        // 每块约三行。第 2 块续用 A，并成为第 3 块读取 B 的来源。
        $rows = $this->collect([$this->query('BEGIN'), ...$this->statement('A', 4),
            ...$this->statement('B', 5), $this->query('COMMIT')], 1024);
        self::assertSame('B', $rows[8]->getSql());
        self::assertSame('A', $rows[3]->getSql());
        self::assertSame('B', $rows[4]->getSql());
        $reverse = array_map(static fn($row) => $row->getSql(), iterator_to_array($rows->reverse(), false));
        self::assertSame('BBBBBAAAA', implode('', $reverse));
        $blocks = iterator_to_array($rows->blocks(), false);
        $this->expectException(\UnexpectedValueException::class);
        (new EventCodec())->decode($blocks[1]);
    }
}
