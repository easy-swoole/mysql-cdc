<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Data\RowsQuery;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Buffer\EventFile;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventCollection;
use EasySwoole\MysqlCdc\EventType as ChangeType;
use EasySwoole\MysqlCdc\Exception\EventReversalException;
use EasySwoole\MysqlCdc\Exception\TransactionBufferException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionMetadata;
use PHPUnit\Framework\Attributes\TestWith;

final class EventBufferTest extends SubscriptionTestCase
{
    private string $directory;

    protected function setUp(): void
    {
        parent::setUp();
        $this->directory = $this->store->path . '.temp';
        mkdir($this->directory);
        file_put_contents($this->directory . '/other', 'keep');
    }

    protected function tearDown(): void
    {
        unlink($this->directory . '/other');
        rmdir($this->directory);
        parent::tearDown();
    }

    private function session(int $bytes = 1, string $suffix = ''): SubscriptionSession
    {
        return SubscriptionSession::fromConfig(new Config([
            'tempDir' => $this->directory . $suffix, 'transactionBufferBytes' => $bytes,
        ]));
    }

    private function input(): array
    {
        return [$this->query('BEGIN'), ...$this->insert('t', 1), ...$this->insert('t', 2),
            ...$this->insert('t', 3), $this->query('COMMIT')];
    }

    /** @param list<RowsQuery> $sources */
    private function rows(int $bytes, int $count, array $sources = []): EventCollection
    {
        $schema = new SchemaRepository();
        $schema->apply('test', 'CREATE TABLE t (id INT PRIMARY KEY)');
        $table = $schema->getTable('test', 't');
        $buffer = new EventBuffer(new BufferOptions($bytes, $this->directory));
        for ($i = 0; $i < $count; ++$i) {
            $buffer->append(Event::dml(ChangeType::INSERT, 'test', 't', $table, null, ['id' => $i], 1, $sources[$i] ?? null));
        }
        return $buffer->finish();
    }

    #[TestWith([1])]
    #[TestWith([16384])]
    #[TestWith([262144])]
    public function testBidirectionalOffsetsAndIndependentIterators(int $bytes): void
    {
        $events = $this->rows($bytes, 2000);
        $forward = $back = $stream = 0;
        for ($i = 0; $i < 2000; ++$i) {
            $forward += $events[$i]->getAfter()['id'];
        }
        for ($i = 1999; $i >= 0; --$i) {
            $back += $events[$i]->getAfter()['id'];
        }
        $reverse = $events->reverse();
        $jumps = [1999, 0, 1001, 499, 500, 1500, 1499, 30, 1590];
        foreach ($events as $i => $event) {
            $stream += $event->getAfter()['id'];
            if (isset($jumps[$i])) {
                $index = $jumps[$i];
                self::assertSame($index, $events[$index]->getAfter()['id']);
                self::assertSame(1999 - $i, $reverse->current()->getAfter()['id']);
                $reverse->next();
            }
        }
        self::assertSame([1999000, 1999000, 1999000], [$forward, $back, $stream]);
        foreach ([-1, 2000] as $index) {
            try {
                $events[$index];
                self::fail('越界下标不能命中缓存');
            } catch (\OutOfBoundsException $error) {
                self::assertFalse(isset($events[$index]));
            }
        }
    }

    /** S407。两条语句均跨块，交错访问时各自复用结构，来源 SQL 仍按语句切换。 */
    public function testInterleavedFileReadersReuseSchemasWithinEachRead(): void
    {
        $a = new RowsQuery('INSERT INTO t VALUES (0),(1)');
        $b = new RowsQuery('INSERT INTO t VALUES (2),(3)');
        $sources = [$a, $a, $b, $b];
        $events = $this->rows(1, 4, $sources);
        self::assertTrue($events->isFileBacked());
        $reverse = $events->reverse();
        $jumps = [3, 0, 2, 1];
        $tables = [];
        foreach ($events as $i => $forward) {
            self::assertSame(3 - $i, $reverse->key());
            $reads = [
                'forward' => [$i, $forward],
                'reverse' => [3 - $i, $reverse->current()],
                'index' => [$jumps[$i], $events[$jumps[$i]]],
            ];
            foreach ($reads as $reader => [$id, $event]) {
                self::assertSame(['id' => $id], $event->getAfter());
                self::assertSame(['id'], $event->getPrimaryKey());
                self::assertSame($sources[$id]->sql, $event->getSql());
                $tables[$reader] ??= $event->getSchema();
                self::assertSame($tables[$reader], $event->getSchema());
            }
            $reverse->next();
        }
        self::assertFalse($reverse->valid());
        $tx = new Transaction(new TransactionMetadata(null, null, 1, 'source', self::FILE, 4, 157, 1), $events, []);
        $back = $tx->toBackEvents();
        self::assertTrue($back->isFileBacked());
        self::assertCount(4, $back);
        foreach ($back as $i => $event) {
            self::assertSame(ChangeType::DELETE, $event->getType());
            self::assertSame(['id' => 3 - $i], $event->getBefore());
            self::assertNull($event->getSql());
            $backTable ??= $event->getSchema();
            self::assertSame($backTable, $event->getSchema());
        }
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testSequentialOffsetsNeverReadAPreviousBlockAgain(bool $reverse): void
    {
        $events = $this->rows(1024, 23);
        $file = (new \ReflectionProperty($events, 'events'))->getValue($events);
        $handle = (new \ReflectionProperty($file, 'handle'))->getValue($file);
        // 每次命中新块就破坏其载荷。后续相邻访问必须复用已解码块或直接读下一块。
        $last = null;
        foreach ($reverse ? range(22, 0) : range(0, 22) as $i) {
            self::assertSame($i, $events[$i]->getAfter()['id']);
            $start = (new \ReflectionProperty($file, 'start'))->getValue($file);
            if ($start !== $last) {
                fseek($handle, $start + 16);
                $byte = fread($handle, 1);
                fseek($handle, $start + 16);
                fwrite($handle, $byte ^ "\xff");
                $last = $start;
            }
        }
        $this->expectException(TransactionBufferException::class);
        $events[$reverse ? 22 : 0];
    }

    public function testRepeatedAndReverseReadsSurviveCallback(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $input = $this->input();
        $start = $this->store->load();
        try {
            $this->session(1, '/missing')->subscribe($start, $input, $this->store,
                new SubscriptionOptions(static fn() => self::fail()));
            self::fail('溢出时必须使用配置的目录');
        } catch (TransactionBufferException $error) {
            self::assertStringContainsString('/missing', $error->getMessage());
            self::assertEquals($start, $this->store->load());
        }
        $calls = [];
        $this->session()->subscribe($start, $input, $this->store,
            new SubscriptionOptions(function (Transaction $tx) use (&$calls): void {
                $calls[] = $tx;
                self::assertSame(['.', '..', 'other'], scandir($this->directory));
            }));
        self::assertCount(1, $calls);
        $tx = $calls[0];
        self::assertTrue($tx->hasEvents());
        self::assertSame(3, $tx->getEventCount());
        $events = $tx->getEvents();
        self::assertCount(3, $events);
        self::assertFalse(isset($events[3]));
        foreach ($events as $index => $event) {
            self::assertSame($index + 1, $event->getAfter()['id']);
            self::assertSame(3, $events[2]->getAfter()['id']);
        }
        $ids = [];
        foreach ($tx->toBackEvents() as $index => $event) {
            self::assertSame(count($ids), $index);
            $ids[] = $event->getBefore()['id'];
        }
        self::assertSame([3, 2, 1], $ids);
        self::assertSame(1, $events[0]->getAfter()['id']);
        $this->expectException(\LogicException::class);
        unset($events[0]);
    }

    public function testMemoryOnlyAndMixedDdlPreflight(): void
    {
        $input = [$this->query('BEGIN'), $this->query('CREATE TABLE t (id INT)'),
            ...$this->insert('t', 9), $this->query('COMMIT')];
        $this->session()->subscribe($this->initial, $input, $this->store,
            new SubscriptionOptions(static function (Transaction $tx): void {
                self::assertSame($tx->getDdlEvents()[0], $tx->getEvents()[0]);
                try {
                    $tx->toBackEvents();
                    self::fail();
                } catch (EventReversalException $error) {
                    self::assertSame('IRREVERSIBLE_DDL', $error->reason);
                    self::assertSame(0, $error->eventIndex);
                }
                self::assertSame(9, $tx->getEvents()[1]->getAfter()['id']);
            }));
        $this->session(8192, '/missing')->subscribe($this->store->load(), $this->input(), $this->store);
        self::assertSame($this->position, $this->store->load()->position);
    }

    public function testFailedCallbackDoesNotConfirmSpill(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $start = $this->store->load();
        $events = $this->input();
        $failure = new \RuntimeException('下游中断');
        try {
            $this->session()->subscribe($start, $events, $this->store,
                new SubscriptionOptions(static fn() => throw $failure));
            self::fail();
        } catch (\RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($start, $this->store->load());
        $this->session()->subscribe($start, $events, $this->store,
            new SubscriptionOptions(static fn(Transaction $tx) => self::assertSame(3, $tx->getEventCount())));
        self::assertSame(['.', '..', 'other'], scandir($this->directory));
    }

    public function testSeekSkipsOrdinaryRowStorageOnly(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $start = $this->store->load();
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $events = $this->input();
            $seek = SubscriptionSession::fromConfig(new Config([
                'transactionBufferBytes' => 1,
                'tempDir' => $this->directory . '/missing',
            ]));
            $tracker = $seek->seek($start, $events, $stage);
            $next = $stage->stagedCheckpoint($start, $tracker->freeze(self::FILE, $this->position));
            self::assertSame($start->tables, $next->tables);
            self::assertSame($this->position, $next->position);
            $this->position = $start->position;
            $xa = "X'61',X'',1";
            $this->expectException(TransactionBufferException::class);
            $seek->seek($start, [$this->query("XA START {$xa}"),
                ...$this->insert('t', 1), $this->query("XA END {$xa}"),
                $this->xaPrepare('a')], $stage);
        } finally {
            $stage->close();
            $lock->release();
            unlink($this->store->path . '.lock');
        }
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testShortReadDuringDeliveryLeavesPreviousPosition(bool $byIndex): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $before = $this->store->load();
        try {
            $this->session()->subscribe($before, $this->input(), $this->store,
                new SubscriptionOptions(static function (Transaction $tx) use ($byIndex): void {
                    $events = $tx->getEvents();
                    if ($byIndex) {
                        self::assertSame(1, $events[0]->getAfter()['id']);
                    }
                    // 匿名文件没有路径，直接对测试事务的句柄注入截断。
                    $file = (new \ReflectionProperty($events, 'events'))->getValue($events);
                    self::assertInstanceOf(EventFile::class, $file);
                    $handle = (new \ReflectionProperty($file, 'handle'))->getValue($file);
                    self::assertTrue(ftruncate($handle, 8));
                    if ($byIndex) {
                        $events[1];
                    } else {
                        iterator_to_array($events);
                    }
                }));
            self::fail();
        } catch (TransactionBufferException $error) {
            self::assertStringContainsString('缓存', $error->getMessage());
        }
        self::assertEquals($before, $this->store->load());
    }

    public function testAnonymousFileHasNoDirectoryEntry(): void
    {
        $options = new BufferOptions(1, $this->directory);
        $first = $options->open();
        $second = $options->open();
        fwrite($first, 'a');
        fwrite($second, 'b');
        self::assertSame(0, fstat($first)['nlink']);
        self::assertSame(0, fstat($second)['nlink']);
        fclose($first);
        rewind($second);
        self::assertSame('b', fread($second, 1));
        fclose($second);
        self::assertSame(['.', '..', 'other'], scandir($this->directory));
    }

    #[TestWith(['COMMIT'])]
    #[TestWith(['ROLLBACK'])]
    #[TestWith(['XID'])]
    public function testIdleStreamReleasesCompletedCollection(string $end): void
    {
        $reference = null;
        $stream = (function () use ($end, &$reference) {
            yield $this->query('CREATE TABLE t (id INT)');
            yield $this->query('BEGIN');
            yield from $this->insert('t', 7);
            yield $end === 'XID' ? $this->nextEvent(EventType::XID, pack('P', 1)) : $this->query($end);
            self::assertInstanceOf(\WeakReference::class, $reference);
            self::assertNull($reference->get());
            yield self::event(EventType::HEARTBEAT, self::FILE, $this->position);
        })();
        $this->session()->subscribe($this->initial, $stream, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$reference) {
                if (!$tx->isDdl()) {
                    self::assertTrue($tx->getEvents()->isFileBacked());
                    $reference = \WeakReference::create($tx->getEvents());
                }
            }));
    }

    public function testStopDuringAssemblyFlushesOnlyPreviousCompleteGroup(): void
    {
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store);
        $base = $this->store->load();
        $session = new SubscriptionSession(batchSize: 10, buffer: new BufferOptions(1, $this->directory), stopping: fn() => $this->stopping);
        $first = $this->input();
        $confirmed = $this->position;
        $stream = (function () use ($first) {
            yield from $first;
            yield $this->query('BEGIN');
            yield from $this->insert('t', 7);
            $this->stopping = true;
            yield self::event(EventType::HEARTBEAT, self::FILE, $this->position);
            self::fail('停止后不得继续读取');
        })();
        $seen = [];
        $session->subscribe($base, $stream, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen) {
                $seen[] = $tx->getEndPosition();
            }));
        self::assertSame([$confirmed], $seen);
        self::assertSame($confirmed, $this->store->load()->position);
    }
}
