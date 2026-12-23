<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Workload;

use Closure;
use EasySwoole\MysqlCdc\Runtime\SchemaSnapshotReader;
use EasySwoole\MysqlCdc\Runtime\SourceInspector;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\Mysqli\Protocol\Connection;

/** V05。仅在隔离实例运行，比较读取字典和补齐索引定义的成本。 */
final class SnapshotTest extends MySqlTestCase
{
    public function testSnapshotScaling(): void
    {
        $this->runInCoroutine(function (): void {
            $this->config->setCharset('utf8mb4');
            $primary = new Connection($this->config);
            $primary->connect();
            $database = 'snapshot_' . bin2hex(random_bytes(5));
            try {
                $primary->query("CREATE DATABASE {$database}");
                try {
                    $primary->query("USE {$database}");
                    $this->config->setDatabase($database);
                    $identity = self::setupSession($primary);
                    $version = ServerVersion::number($identity['version']);
                    $created = 0;
                    foreach ([100, 1000, 5000] as $count) {
                        while ($created < $count) {
                            ++$created;
                            $primary->query("CREATE TABLE t{$created} (id INT PRIMARY KEY, v INT, KEY ix(v))");
                        }
                        $serial = $this->sample($primary, $identity, $version, $count, false);
                        $parallel = $this->sample($primary, $identity, $version, $count, true);
                        self::assertSame($serial, $parallel);
                        unset($serial, $parallel);
                    }
                } finally {
                    $primary->query("DROP DATABASE {$database}");
                }
            } finally {
                $primary->close();
            }
        });
    }

    private static function setupSession(Connection $sql): array
    {
        $sql->query("SET SESSION sql_quote_show_create = 1, SESSION sql_mode = ''");
        return $sql->query('SELECT @@server_uuid AS uuid, @@server_id AS source_id, DATABASE() AS db_name,
            VERSION() AS version, @@lower_case_table_names AS lower_case_table_names')[0];
    }

    private function sample(Connection $primary, array $identity, int $version, int $count, bool $parallel): array
    {
        $queries = $workers = 0;
        $query = static function (Connection $connection) use (&$queries): Closure {
            return static function (string $sql) use ($connection, &$queries): array {
                if (str_starts_with($sql, 'SHOW CREATE TABLE')) {
                    ++$queries;
                }
                return $connection->query($sql);
            };
        };
        $withWorker = function (Closure $run) use ($identity, $query, &$workers): void {
            ++$workers;
            $worker = new Connection(clone $this->config);
            try {
                $worker->connect();
                SourceInspector::checkWorkerSource($identity, self::setupSession($worker));
                $run($query($worker));
            } finally {
                $worker->close();
            }
        };
        $reader = new SchemaSnapshotReader($query($primary), $parallel ? $withWorker : null);
        $start = hrtime(true);
        $snapshot = $reader->read($version);
        $elapsed = (hrtime(true) - $start) / 1e6;
        printf("V05 tables=%d connections=%d show_create=%d elapsed_ms=%.1f\n", $count, $workers + 1, $queries, $elapsed);
        self::assertSame($parallel ? 3 : 0, $workers);
        self::assertSame($count, $queries);
        self::assertCount($count, $snapshot[0]);
        return $snapshot;
    }
}
