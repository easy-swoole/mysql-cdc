<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use PHPUnit\Framework\Attributes\TestWith;

final class SchemaDecoderTest extends MySqlTestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(19009);
        $this->config->setTimeout(3.0);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-history-'));
    }

    protected function tearDown(): void
    {
        $this->removeCheckpoint();
    }

    #[TestWith([16383, 'varchar(16383)'])]
    #[TestWith([16384, 'mediumtext'])]
    public function testResumeUsesConvertedVarcharCapacity(int $length, string $expected): void
    {
        $this->runInCoroutine(function () use ($length, $expected): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $name = 'capacity_' . bin2hex(random_bytes(5));
            try {
                $sql->query("SET SESSION sql_mode='NO_ENGINE_SUBSTITUTION'");
                $sql->query("CREATE TABLE {$name} (v VARCHAR({$length})) CHARSET latin1");
                $cdc = new MysqlCdc($this->config);
                $cdc->initialize();
                $sql->query("ALTER TABLE {$name} CONVERT TO CHARACTER SET utf8mb4");
                $sql->query("INSERT INTO {$name} VALUES (REPEAT(_utf8mb4 0xF09F9880, {$length}))");
                $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc): void {
                    self::assertTrue($tx->isDdl());
                    $cdc->stop();
                })->subscribe(StartupMode::RESUME);

                $resumed = new MysqlCdc($this->config);
                $column = $resumed->getCheckpoint()->tables[$name][0];
                self::assertSame($expected, $column['COLUMN_TYPE']);
                self::assertSame('utf8mb4', $column['CHARACTER_SET_NAME']);
                $row = $resumed->rows(StartupMode::RESUME)->current();
                self::assertSame(['v' => str_repeat("\u{1F600}", $length)], $row->after);
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$name}");
                $sql->close();
            }
        });
    }

    /** S410、S411。源端的同名条件建表只产生提示，但仍会写入 QUERY。 */
    #[TestWith([true])]
    #[TestWith([false])]
    public function testViewNameReuseMapsRealColumn(bool $beforeSnapshot): void
    {
        $this->runInCoroutine(function () use ($beforeSnapshot): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $name = 'report_' . bin2hex(random_bytes(5));
            $view = "CREATE VIEW {$name} AS SELECT 1 AS n";
            try {
                if ($beforeSnapshot) {
                    $sql->query($view);
                }
                $cdc = new MysqlCdc($this->config);
                $start = $cdc->initialize();
                if (!$beforeSnapshot) {
                    $sql->query($view);
                }
                $sql->query("CREATE TABLE IF NOT EXISTS {$name}(dummy INT)");
                self::assertSame(1050, (int) $sql->query('SHOW WARNINGS')[0]['Code']);
                $sql->query("DROP VIEW {$name}");
                $create = "CREATE TABLE IF NOT EXISTS {$name}(id INT)";
                $sql->query($create);
                $sql->query("INSERT INTO {$name} VALUES (7)");
                $row = $cdc->rows(StartupMode::RESUME)->current();
                self::assertSame(['id' => 7], $row->after);
                self::assertSame($beforeSnapshot, isset($start->schemaMetadata['views'][$name]));
                $seen = [];
                $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$seen): void {
                    $event = $tx->getEvents()[0];
                    if ($tx->isDdl()) {
                        $seen[] = $event->getSql();
                    } else {
                        $seen[] = $event->getAfter();
                        self::assertStringContainsString('(`id`) VALUES (?)', $event->toSql()->sql);
                        $cdc->stop();
                    }
                })->subscribe(StartupMode::RESUME);
                self::assertSame([$create, ['id' => 7]], $seen);
                $saved = (new MysqlCdc($this->config))->getCheckpoint();
                self::assertSame('id', $saved->tables[$name][0]['COLUMN_NAME']);
                self::assertArrayNotHasKey($name, $saved->schemaMetadata['views'] ?? []);
            } finally {
                $sql->query("DROP VIEW IF EXISTS {$name}");
                $sql->query("DROP TABLE IF EXISTS {$name}");
                $sql->close();
            }
        });
    }

    /** S408、S409。建表和改表后停在 DDL 位点，重开 SQLite 验证第一行及可写列。 */
    public function testResumeWithNamedColumnChecksAndBooleanExpressions(): void
    {
        $this->runInCoroutine(function (): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $name = 'checks_' . bin2hex(random_bytes(5));
            try {
                $cdc = new MysqlCdc($this->config);
                $cdc->initialize();
                $sql->query("CREATE TABLE {$name} (id INT PRIMARY KEY, n INT, `TRUE` INT,
                    g INT AS (n + TRUE) STORED, f INT AS (n + FALSE) STORED,
                    ref_n INT AS (`TRUE` + n) STORED, flag INT AS (IF(n > 0, TRUE, FALSE)) STORED)");
                $sql->query("ALTER TABLE {$name} ADD qty INT CONSTRAINT ck_{$name} CHECK (qty >= 0) NOT ENFORCED AFTER id");
                $sql->query("INSERT INTO {$name} (id, qty, n, `TRUE`) VALUES (1, -3, 4, 9)");
                $ddl = 0;
                $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$ddl): void {
                    self::assertTrue($tx->isDdl());
                    if (++$ddl === 2) {
                        $cdc->stop();
                    }
                })->subscribe(StartupMode::RESUME);

                $resumed = new MysqlCdc($this->config);
                $resumed->setOnTransaction(static function (Transaction $tx) use ($resumed): void {
                    $event = $tx->getEvents()[0];
                    self::assertSame(['id'], $event->getPrimaryKey());
                    self::assertSame(['id' => 1, 'qty' => -3, 'n' => 4, 'TRUE' => 9,
                        'g' => 5, 'f' => 4, 'ref_n' => 13, 'flag' => 1], $event->getAfter());
                    self::assertSame([1, -3, 4, 9], $event->toSql()->parameters);
                    $flag = $event->getSchema()->columns()[7]->attributes;
                    self::assertFalse($flag->expressionNormalized);
                    self::assertSame('IF(n > 0, TRUE, FALSE)', $flag->expression);
                    $resumed->stop();
                })->subscribe(StartupMode::RESUME);
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$name}");
                $sql->close();
            }
        });
    }

    public function testResumeReplaysHistoricalNamesAcrossAlterRotateAndRecreate(): void
    {
        $this->runInCoroutine(function (): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $name = 'history_' . bin2hex(random_bytes(5));
            $next = $name . '_new';
            $other = 'outside_' . bin2hex(random_bytes(5));
            try {
                $sql->query("CREATE TABLE {$name} (id INT PRIMARY KEY, a INT, b INT)");
                $sql->query("CREATE DATABASE {$other}");
                $sql->query("CREATE TABLE {$other}.{$name} (a INT)");
                $checkpoint = (new MysqlCdc($this->config))->initialize();

                // 停机期间既有同类型列重排，又有增删列、表改名和同名重建。
                $sql->query("INSERT INTO {$name} VALUES (1,10,20),(2,30,NULL)");
                $sql->query("ALTER TABLE {$name} MODIFY b INT AFTER id");
                $sql->query("UPDATE {$name} SET a=11 WHERE id=1");
                $sql->query("USE {$other}");
                $sql->query('SET NAMES latin1');
                $sql->query("ALTER TABLE {$name} ADD shadow INT COMMENT 'caf\xe9'");
                $sql->query('SET NAMES utf8mb4');
                $sql->query("INSERT INTO {$name} VALUES (8,9)");
                $sql->query("SET SESSION sql_mode='ANSI_QUOTES,NO_BACKSLASH_ESCAPES,REAL_AS_FLOAT'");
                $sql->query("ALTER TABLE cdc_test.{$name} RENAME COLUMN a TO \"金额\",
                    ADD state ENUM('x','a\\nb') AFTER id, ADD rate REAL");
                $sql->query("UPDATE cdc_test.{$name} SET state='a\\nb', rate=1.5 WHERE id=1");
                $sql->query('FLUSH BINARY LOGS');
                $sql->query("ALTER TABLE cdc_test.{$name} DROP COLUMN b");
                $sql->query("RENAME TABLE cdc_test.{$name} TO cdc_test.{$next}");
                $sql->query("DELETE FROM cdc_test.{$next} WHERE id=1");
                $sql->query("DROP TABLE cdc_test.{$next}");
                $sql->query("CREATE TABLE cdc_test.{$next} (latest INT PRIMARY KEY)");
                $sql->query("INSERT INTO cdc_test.{$next} VALUES (42)");

                $one = ['id' => 1, 'a' => 10, 'b' => 20];
                $two = ['id' => 2, 'a' => 30, 'b' => null];
                $before = ['id' => 1, 'b' => 20, 'a' => 10];
                $after = ['id' => 1, 'b' => 20, 'a' => 11];
                $added = ['id' => 1, 'state' => null, 'b' => 20, '金额' => 11, 'rate' => null];
                $changed = ['id' => 1, 'state' => 'a\nb', 'b' => 20, '金额' => 11, 'rate' => 1.5];
                $deleted = ['id' => 1, 'state' => 'a\nb', '金额' => 11, 'rate' => 1.5];
                $expected = [
                    [$name, EventType::WRITE_ROWS, null, $one],
                    [$name, EventType::WRITE_ROWS, null, $two],
                    [$name, EventType::UPDATE_ROWS, $before, $after],
                    [$name, EventType::UPDATE_ROWS, $added, $changed],
                    [$next, EventType::DELETE_ROWS, $deleted, null],
                    [$next, EventType::WRITE_ROWS, null, ['latest' => 42]],
                ];
                // 在读过两次改表后中断，重新打开 SQLite 仍须从最初的列顺序开始。
                foreach ([4, 6] as $limit) {
                    $cdc = new MysqlCdc($this->config);
                    $actual = [];
                    foreach ($cdc->rows(StartupMode::RESUME) as $i => $row) {
                        self::assertSame('cdc_test', $row->database);
                        $actual[] = [$row->table, $row->event->type, $row->before, $row->after];
                        self::assertSame($expected[$i], $actual[$i]);
                        if ($i === 0) {
                            $original = $row->schema;
                        }
                        if (count($actual) === $limit) {
                            break;
                        }
                    }
                    self::assertCount($limit, $actual);
                    self::assertSame(['id', 'a', 'b'], $original->getColumnNames());
                    self::assertEquals($checkpoint, $cdc->getCheckpoint());
                }
            } finally {
                $sql->query("DROP TABLE IF EXISTS cdc_test.{$name}, cdc_test.{$next}");
                $sql->query("DROP DATABASE IF EXISTS {$other}");
                $sql->close();
            }
        });
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testCrossDatabaseImportStopsAndReleasesSubscription(bool $like): void
    {
        $this->runInCoroutine(function () use ($like): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $name = 'import_' . bin2hex(random_bytes(5));
            $other = 'outside_' . bin2hex(random_bytes(5));
            try {
                $sql->query("CREATE DATABASE {$other}");
                $sql->query("CREATE TABLE {$other}.{$name} (id INT PRIMARY KEY)");
                $cdc = new MysqlCdc($this->config);
                $checkpoint = $cdc->initialize();
                $sql->query($like
                    ? "CREATE TABLE cdc_test.{$name} LIKE {$other}.{$name}"
                    : "RENAME TABLE {$other}.{$name} TO cdc_test.{$name}");
                $sql->query("INSERT INTO {$name} VALUES (1)");
                try {
                    $cdc->rows()->current();
                    self::fail('缺少源表历史结构时不应交付后续行');
                } catch (BinlogException $error) {
                    self::assertStringContainsString('跨订阅库', $error->getMessage());
                }
                self::assertEquals($checkpoint, $cdc->initialize(StartupMode::RESUME));
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$name}");
                $sql->query("DROP DATABASE IF EXISTS {$other}");
                $sql->close();
            }
        });
    }
}
