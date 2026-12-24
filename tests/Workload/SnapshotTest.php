<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Workload;

use EasySwoole\MysqlCdc\Runtime\SchemaSnapshotReader;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\Mysqli\Protocol\Connection;

/** V05。仅在隔离实例运行，核对批量采集的查询次数、表数量及主键。 */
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
                    $created = 0;
                    foreach ([100, 1000, 5000] as $count) {
                        while ($created < $count) {
                            ++$created;
                            $primary->query("CREATE TABLE t{$created} (id INT PRIMARY KEY, v INT, KEY ix(v))");
                        }
                        $queries = 0;
                        $reader = new SchemaSnapshotReader(static function (string $sql) use ($primary, &$queries): array {
                            ++$queries;
                            return $primary->query($sql);
                        });
                        $start = hrtime(true);
                        [$tables, $metadata] = $reader->read();
                        fprintf(STDERR, "%d tables, %d queries, %.1f ms\n", $count, $queries, (hrtime(true) - $start) / 1e6);
                        self::assertSame(3, $queries);
                        self::assertCount($count, $tables);
                        self::assertCount($count, $metadata['tables']);
                        foreach ($metadata['tables'] as $table) {
                            self::assertSame([['column' => 'id']], $table['primaryKey']);
                        }
                        unset($tables, $metadata);
                    }
                } finally {
                    // 大批量清理 5,000 张表可能超过驱动默认超时，采集本身沿用原超时。
                    $primary->query("DROP DATABASE {$database}", 180.0);
                }
            } finally {
                $primary->close();
            }
        });
    }
}
