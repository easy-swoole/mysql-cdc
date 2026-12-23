<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Workload;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Runtime\BinlogScanner;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\Mysqli\Protocol\Connection;

/** S98。在隔离实例重复读取同一段真实日志，计时包含建立连接和区间读取。 */
final class ScanTest extends MySqlTestCase
{
    public function testModesOnSameLogRange(): void
    {
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(19358);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-scan-'));
        $this->runInCoroutine(function (): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $table = 'scan_' . bin2hex(random_bytes(5));
            try {
                $sql->query("CREATE TABLE {$table} (id INT AUTO_INCREMENT PRIMARY KEY, b BLOB)");
                $from = (new MysqlCdc($this->config))->initialize();
                $values = implode(',', array_fill(0, 64, "(REPEAT(X'00FF',4096))"));
                for ($i = 0; $i < 64; ++$i) {
                    $sql->query("INSERT INTO {$table} (b) VALUES {$values}");
                }
                $logs = $sql->query('SHOW BINARY LOGS');
                $last = $logs[array_key_last($logs)];
                $scanner = new BinlogScanner($this->config, $from->serverUuid);
                $baseline = null;
                foreach (DecodeMode::cases() as $mode) {
                    $history = new BinlogHistory();
                    $history->rememberFiles($logs);
                    $count = $bytes = $rows = 0;
                    if (function_exists('memory_reset_peak_usage')) {
                        memory_reset_peak_usage();
                    }
                    $start = hrtime(true);
                    $events = $scanner->range($from, $last['Log_name'], (int) $last['File_size'], $mode);
                    foreach ($history->track($from, $events) as $event) {
                        if ($event->type === EventType::WRITE_ROWS) {
                            ++$rows;
                            self::assertSame($mode === DecodeMode::FULL, $event->data !== null);
                        }
                        if ($event->type === EventType::ROTATE && !$event->nextPosition
                            || $event->type === EventType::FORMAT_DESCRIPTION && !$count) {
                            continue;
                        }
                        ++$count;
                        $bytes += strlen($event->raw);
                    }
                    $elapsed = (hrtime(true) - $start) / 1e6;
                    self::assertGreaterThan(0, $rows);
                    self::assertGreaterThan(32 * 1024 * 1024, $bytes);
                    $actual = [$count, $bytes, $history->file, $event->nextPosition];
                    $baseline ??= $actual;
                    self::assertSame($baseline, $actual);
                    printf("S98 mode=%s events=%d bytes=%d elapsed_ms=%.1f peak_mib=%.1f\n",
                        $mode->name, $count, $bytes, $elapsed, memory_get_peak_usage(true) / 1048576);
                }
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$table}");
                $sql->close();
                $this->removeCheckpoint();
            }
        });
    }
}
