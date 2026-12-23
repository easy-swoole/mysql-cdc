<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\EventReversalException;
use EasySwoole\MysqlCdc\Exception\TransactionBufferException;
use EasySwoole\MysqlCdc\Storage\BufferOptions;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\EventFile;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;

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

    public function testRepeatedAndReverseReadsSurviveCallback(): void
    {
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $input = $this->input();
        $start = $this->store->load();
        try {
            $this->session(1, '/missing')->run($start, $input, $this->store, static fn() => self::fail());
            self::fail('溢出时必须使用配置的目录');
        } catch (TransactionBufferException $error) {
            self::assertStringContainsString('/missing', $error->getMessage());
            self::assertEquals($start, $this->store->load());
        }
        $calls = [];
        $this->session()->run($start, $input, $this->store, function (Transaction $tx) use (&$calls): void {
            $calls[] = $tx;
            self::assertSame(['.', '..', 'other'], scandir($this->directory));
        });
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
        $this->session()->run($this->initial, $input, $this->store, static function (Transaction $tx): void {
            self::assertSame($tx->getDdlEvents()[0], $tx->getEvents()[0]);
            try {
                $tx->toBackEvents();
                self::fail();
            } catch (EventReversalException $error) {
                self::assertSame('IRREVERSIBLE_DDL', $error->reason);
                self::assertSame(0, $error->eventIndex);
            }
            self::assertSame(9, $tx->getEvents()[1]->getAfter()['id']);
        });
        $this->session(8192, '/missing')->run($this->store->load(), $this->input(), $this->store, null);
        self::assertSame($this->position, $this->store->load()->position);
    }

    public function testFailedCallbackDoesNotConfirmSpill(): void
    {
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $start = $this->store->load();
        $events = $this->input();
        $failure = new \RuntimeException('下游中断');
        try {
            $this->session()->run($start, $events, $this->store, static fn() => throw $failure);
            self::fail();
        } catch (\RuntimeException $error) {
            self::assertSame($failure, $error);
        }
        self::assertEquals($start, $this->store->load());
        $this->session()->run($start, $events, $this->store,
            static fn(Transaction $tx) => self::assertSame(3, $tx->getEventCount()));
        self::assertSame(['.', '..', 'other'], scandir($this->directory));
    }

    public function testSeekSkipsOrdinaryRowStorageOnly(): void
    {
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $start = $this->store->load();
        $lock = new SubscriptionLock($this->store->path);
        $stage = new CheckpointStore($lock->createWorkFile());
        try {
            $stage->stage($this->store->path);
            $events = $this->input();
            $tracker = $this->session(1, '/missing')->run($start, $events, $stage, null);
            $next = $stage->stagedCheckpoint($start, $tracker->freeze(self::FILE, $this->position));
            self::assertSame($start->tables, $next->tables);
            self::assertSame($this->position, $next->position);
            $this->position = $start->position;
            $xa = "X'61',X'',1";
            $this->expectException(TransactionBufferException::class);
            $this->session(1, '/missing')->run($start, [$this->query("XA START {$xa}"),
                ...$this->insert('t', 1), $this->query("XA END {$xa}"),
                $this->nextEvent(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . 'a')], $stage, null);
        } finally {
            $stage->close();
            $lock->release();
            unlink($this->store->path . '.lock');
        }
    }

    public function testShortReadDuringDeliveryLeavesPreviousPosition(): void
    {
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $before = $this->store->load();
        try {
            $this->session()->run($before, $this->input(), $this->store, static function (Transaction $tx): void {
                $events = $tx->getEvents();
                // 匿名文件没有路径，直接对测试事务的句柄注入截断。
                $file = (new \ReflectionProperty($events, 'events'))->getValue($events);
                self::assertInstanceOf(EventFile::class, $file);
                $handle = (new \ReflectionProperty($file, 'handle'))->getValue($file);
                self::assertTrue(ftruncate($handle, 8));
                iterator_to_array($events);
            });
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
}
