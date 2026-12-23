<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Workload;

use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use Swoole\Timer;

/** 只在隔离测试实例上单独执行。计时包含连接、历史验证、回调校验及 SQLite 确认。 */
final class ReplayTest extends MySqlTestCase
{
    public function testTenThousandRowsAcrossReorderAndRotation(): void
    {
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(19355);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-volume-'));
        $this->runInCoroutine(function (): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $table = 'volume_' . bin2hex(random_bytes(6));
            try {
                $sql->query("CREATE TABLE {$table} (id INT PRIMARY KEY, a INT, b INT, v VARBINARY(128))");
                $sql->query('FLUSH BINARY LOGS');
                (new MysqlCdc($this->config))->initialize();
                for ($batch = 0; $batch < 100; ++$batch) {
                    if ($batch === 50) {
                        $sql->query("ALTER TABLE {$table} MODIFY b INT AFTER id");
                        $sql->query('FLUSH BINARY LOGS');
                    }
                    $values = [];
                    for ($i = 1; $i <= 100; ++$i) {
                        $id = 100 * $batch + $i;
                        $values[] = "({$id},{$id},-{$id},REPEAT('x',128))";
                    }
                    $sql->query("INSERT INTO {$table} (id,a,b,v) VALUES " . implode(',', $values));
                }
                $count = $txCount = $ddl = 0;
                $start = hrtime(true);
                foreach ([5000, 10000] as $limit) {
                    $cdc = new MysqlCdc($this->config);
                    $timer = Timer::after(60000, $cdc->stop(...));
                    try {
                        $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, $limit, &$count, &$txCount, &$ddl): void {
                            if ($tx->isDdl()) {
                                self::assertSame(5000, $count);
                                ++$ddl;
                                return;
                            }
                            ++$txCount;
                            self::assertCount(100, $tx->getEvents());
                            foreach ($tx->getEvents() as $event) {
                                $id = ++$count;
                                $expected = $id <= 5000 ? ['id'=>$id, 'a'=>$id, 'b'=>-$id] : ['id'=>$id, 'b'=>-$id, 'a'=>$id];
                                self::assertSame($expected + ['v'=>str_repeat('x', 128)], $event->getAfter());
                            }
                            if ($count >= $limit) {
                                $cdc->stop();
                            }
                        })->subscribe(StartupMode::RESUME);
                    } finally {
                        if (Timer::exists($timer)) {
                            Timer::clear($timer);
                        }
                    }
                    self::assertSame($limit, $count);
                    $saved = $cdc->getCheckpoint();
                    self::assertEquals($saved, $cdc->initialize(StartupMode::RESUME));
                    self::assertSame($limit === 5000 ? ['id','a','b','v'] : ['id','b','a','v'],
                        array_column($saved->tables[$table], 'COLUMN_NAME'));
                }
                self::assertSame([100, 1, 10000], [$txCount, $ddl, $count]);
                printf("DML=%d DDL=%d rows=%d elapsed_ms=%.1f peak_mib=%.1f\n",
                    $txCount, $ddl, $count, (hrtime(true) - $start) / 1e6, memory_get_peak_usage(true) / 1048576);
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$table}");
                $sql->close();
                $this->removeCheckpoint();
            }
        });
    }
}
