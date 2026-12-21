<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Workload;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use Generator;
use PHPUnit\Framework\Attributes\TestWith;

/** V07 和 V08。固定构造流，包含事件解码、回调和真实 SQLite 确认，不包含网络。 */
final class RowStreamTest extends SubscriptionTestCase
{
    private const ROWS = 100000;

    private function input(int $transactions, int $parts): Generator
    {
        $id = 0;
        $perEvent = intdiv(self::ROWS, $transactions * $parts);
        $map = pack('Vvv', 1, 0, 1) . "\x04test\0\x01t\0\x01\x03\x00\x00";
        for ($tx = 0; $tx < $transactions; ++$tx) {
            yield $this->query('BEGIN');
            yield $this->nextEvent(EventType::TABLE_MAP, $map);
            for ($part = 1; $part <= $parts; ++$part) {
                $body = pack('VvvvCC', 1, 0, (int) ($part === $parts), 2, 1, 1);
                for ($i = 0; $i < $perEvent; ++$i) {
                    $body .= pack('CV', 0, ++$id);
                }
                yield $this->nextEvent(EventType::WRITE_ROWS, $body);
            }
            yield $this->query('COMMIT');
        }
    }

    #[TestWith([1, 100])]
    #[TestWith([1, 1000])]
    #[TestWith([1, 10000])]
    #[TestWith([100000, 1])]
    public function testRowStream(int $transactions, int $parts): void
    {
        $this->session->run($this->initial, [$this->query('CREATE TABLE t (id INT PRIMARY KEY)')],
            $this->store, static fn(Transaction $tx) => self::assertTrue($tx->isDdl()));
        $start = $this->store->load();
        $calls = $id = 0;
        if (function_exists('memory_reset_peak_usage')) {
            memory_reset_peak_usage();
        }
        $begin = hrtime(true);
        (new SubscriptionSession())->run($start, $this->input($transactions, $parts), $this->store,
            static function (Transaction $tx) use (&$calls, &$id): void {
                ++$calls;
                foreach ($tx->getEvents() as $event) {
                    if ($event->getAfter()['id'] !== ++$id) {
                        self::fail("主键顺序错误，预期 {$id}");
                    }
                }
            });
        $seconds = (hrtime(true) - $begin) / 1e9;
        printf("tx=%d events=%d rows=%d ms=%.1f tx/s=%.1f peak_mib=%.1f\n",
            $calls, $transactions * $parts, $id, $seconds * 1000, $calls / $seconds, memory_get_peak_usage() / 1048576);
        self::assertSame(self::ROWS, $id);
        self::assertSame($transactions, $calls);
        self::assertSame($this->position, $this->store->load()->position);
        self::assertCount($transactions + 1, $this->writes());
    }
}
