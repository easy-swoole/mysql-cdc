<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Workload;

use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use Swoole\Timer;

/** V09。逐行核对 257 列的实际值，包含跨多个 ROWS 事件的事务和独立大字段。 */
final class FieldVolumeTest extends MySqlTestCase
{
    public function testWideRowsAndLargeBinary(): void
    {
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(19356);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-fields-'));
        $this->runInCoroutine(function (): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $table = 'wide_' . bin2hex(random_bytes(5));
            try {
                $fields = [];
                foreach (range(1, 255) as $i) {
                    $fields[] = "c{$i} INT";
                }
                $sql->query("CREATE TABLE {$table} (id INT PRIMARY KEY," . implode(',', $fields) . ', b LONGBLOB)');
                $cdc = new MysqlCdc($this->config);
                $cdc->initialize();
                for ($batch = 0; $batch < 10; ++$batch) {
                    $rows = [];
                    for ($i = 1; $i <= 100; ++$i) {
                        $id = $batch * 100 + $i;
                        $values = [$id];
                        for ($col = 1; $col <= 255; ++$col) {
                            $values[] = ($id + $col) % 2 ? 'NULL' : $col;
                        }
                        $rows[] = '(' . implode(',', $values) . ",X'00FF')";
                    }
                    $sql->query("INSERT INTO {$table} VALUES " . implode(',', $rows));
                }
                $sql->query("INSERT INTO {$table} (id,b) VALUES (1001,REPEAT(X'00FF',524288))");
                $txCount = $id = $end = 0;
                $start = hrtime(true);
                $timer = Timer::after(60000, $cdc->stop(...));
                try {
                    $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$txCount, &$id, &$end): void {
                        ++$txCount;
                        self::assertCount($txCount <= 10 ? 100 : 1, $tx->getEvents());
                        foreach ($tx->getEvents() as $event) {
                            $expected = ['id' => ++$id];
                            for ($col = 1; $col <= 255; ++$col) {
                                $expected["c{$col}"] = $id <= 1000 && ($id + $col) % 2 === 0 ? $col : null;
                            }
                            $expected['b'] = $id <= 1000 ? "\0\xff" : str_repeat("\0\xff", 524288);
                            self::assertSame($expected, $event->getAfter());
                        }
                        if ($id >= 1001) {
                            $end = $tx->getEndPosition();
                            $cdc->stop();
                        }
                    })->subscribe(StartupMode::RESUME);
                } finally {
                    if (Timer::exists($timer)) {
                        Timer::clear($timer);
                    }
                }
                $elapsed = (hrtime(true) - $start) / 1e6;
                self::assertSame([11, 1001], [$txCount, $id]);
                self::assertSame($end, $cdc->getCheckpoint()->position);
                printf("V09 tx=%d rows=%d elapsed_ms=%.1f peak_mib=%.1f\n",
                    $txCount, $id, $elapsed, memory_get_peak_usage(true) / 1048576);
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$table}");
                $sql->close();
                $this->removeCheckpoint();
            }
        });
    }
}
