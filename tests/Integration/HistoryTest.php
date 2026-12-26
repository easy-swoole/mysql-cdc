<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Payload\ZstdFrame;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\TransactionLimitException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Runtime\BinlogScanner;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Runtime\SourceInspector;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use Swoole\Coroutine;

final class HistoryTest extends MySqlTestCase
{
    private const COLUMNS = "id INT PRIMARY KEY, 金额 INT, État INT,
        e ENUM('春','秋'), v ENUM('é','ö') CHARACTER SET latin1,
        s SET('é','ö') CHARACTER SET latin1, KEY Étape (État)";

    private function withTable(callable $test, ?string $columns = self::COLUMNS): void
    {
        $this->config->setServerId(19025);
        $this->config->setDatabase('cdc_test');
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-history-'));
        $this->runInCoroutine(function () use ($test, $columns): void {
            $sql = new Connection($this->config);
            $sql->connect();
            $t = 'history_' . bin2hex(random_bytes(4));
            try {
                if ($columns !== null) {
                    $sql->query("CREATE TABLE {$t} ({$columns})");
                }
                $test($sql, new MysqlCdc($this->config), $t);
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$t}");
                $sql->close();
                $this->removeCheckpoint();
            }
        });
    }

    /** 用真实连接返回与 SHOW BINARY LOG STATUS 相同的两列，无需写满一个日志文件。 */
    public function testSourcePositionAtFileLimit(): void
    {
        $this->withTable(static function (Connection $sql): void {
            self::assertSame(['log.1', 0xffffffff], SourceInspector::position($sql,
                "SELECT 'log.1' AS `File`, 4294967295 AS `Position`"));
            try {
                SourceInspector::position($sql, "SELECT 'log.1' AS `File`, 4294967296 AS `Position`");
                self::fail('建点不能使用越界的源端位置');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::INVALID_POSITION, $error->reason);
            }
        }, null);
    }

    private static function next(MysqlCdc $cdc): Transaction
    {
        $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$received): void {
            $received = $tx;
            $cdc->stop();
        })->subscribe(StartupMode::RESUME);
        return $received;
    }

    /** S416。目标后只有视图消失，当前字典也不能用来解码该目标之后的日志。 */
    public function testResetRejectsMissingHistoricalView(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            if ($sql->query('SELECT @@gtid_mode AS mode')[0]['mode'] !== 'ON') {
                self::markTestSkipped('需要 GTID');
            }
            $sql->query("CREATE VIEW {$t}_view AS SELECT 1 AS n");
            try {
                $cdc->initialize();
                $sql->query("INSERT INTO {$t} VALUES (1)");
                $target = self::next($cdc)->getGtid();
                $before = $cdc->getCheckpoint();
                $sql->query("DROP VIEW {$t}_view");
                try {
                    $cdc->reset(afterGtid: $target);
                    self::fail('不能把没有视图的当前结构套用到历史位点');
                } catch (BootstrapException $error) {
                    self::assertStringContainsString('目标 GTID', $error->getMessage());
                }
                self::assertEquals($before, (new MysqlCdc($this->config))->getCheckpoint());
            } finally {
                $sql->query("DROP VIEW IF EXISTS {$t}_view");
            }
        }, 'id INT PRIMARY KEY');
    }

    /** S410、S413、S415。改名交换对象类型后重启，跳转必须使用当时的视图名。 */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testViewAndBaseTableSwapAcrossRestartAndSeek(bool $gtid): void
    {
        $this->config->setGtidMode($gtid);
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t) use ($gtid): void {
            if ($gtid && $sql->query('SELECT @@gtid_mode AS mode')[0]['mode'] !== 'ON') {
                self::markTestSkipped('需要 GTID');
            }
            $v = $t . '_view';
            $archive = $t . '_archive';
            $this->config->setTables([$t]);
            try {
                $sql->query("CREATE VIEW {$v} AS SELECT 1 AS n");
                $first = $cdc->initialize();
                self::assertArrayNotHasKey($v, $first->tables);
                self::assertTrue($first->schemaMetadata['views'][$v]);
                self::assertSame($first->schemaMetadata, $cdc->syncSchema()->schemaMetadata);
                $sql->query("RENAME TABLE {$v} TO {$v}_next");
                $rename = "RENAME TABLE {$t} TO {$t}_tmp, {$v}_next TO {$t}, {$t}_tmp TO {$archive}";
                $sql->query($rename);
                $sql->query("INSERT INTO {$archive} VALUES (31)");
                $sql->query("CREATE TABLE IF NOT EXISTS {$t}(dummy INT)");
                $sql->query("DROP VIEW {$t}");
                $sql->query("CREATE TABLE IF NOT EXISTS {$t}(new_id INT)");
                $logs = $sql->query('SHOW BINARY LOGS');
                $target = end($logs);
                $sql->query("INSERT INTO {$t} VALUES (42)");

                $event = self::next($cdc)->getEvents()[0];
                self::assertSame($rename, $event->getSql());
                self::assertNull($event->getTable());
                self::assertSame([$t, $t . '_tmp'], array_column($event->getDdlOperations(), 'table'));
                self::assertSame([$t . '_tmp', $archive], array_column($event->getSchemaChanges(), 'afterTable'));
                $this->config->setTables([]);
                $reader = new MysqlCdc($this->config);
                $saved = $reader->getCheckpoint();
                self::assertTrue($saved->schemaMetadata['views'][$t]);
                self::assertArrayNotHasKey($t, $saved->tables);
                self::assertArrayNotHasKey($t . '_tmp', $saved->tables);
                self::assertSame(['old_id' => 31], self::next($reader)->getEvents()[0]->getAfter());
                $reader = new MysqlCdc($this->config);
                if ($gtid) {
                    foreach ($reader->events(StartupMode::RESUME) as $raw) {
                        if ($raw->type === EventType::GTID && $raw->nextPosition > (int) $target['File_size']) {
                            $id = $raw->data->identifier();
                            break;
                        }
                    }
                    $next = $reader->seekToGtid($id);
                } else {
                    $next = $reader->seekToPosition($target['Log_name'], (int) $target['File_size']);
                }
                self::assertSame((int) $target['File_size'], $next->position);
                self::assertArrayNotHasKey($t, $next->schemaMetadata['views'] ?? []);
                self::assertSame('new_id', $next->tables[$t][0]['COLUMN_NAME']);
                self::assertSame(['new_id' => 42], self::next(new MysqlCdc($this->config))->getEvents()[0]->getAfter());
            } finally {
                $sql->query("DROP VIEW IF EXISTS {$t}, {$v}, {$v}_next");
                $sql->query("DROP TABLE IF EXISTS {$archive}, {$t}_tmp");
            }
        }, 'old_id INT PRIMARY KEY');
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testSeekToPositionRetainsSchemaAndPreparedRows(bool $gtid): void
    {
        $this->config->setGtidMode($gtid);
        $this->config->setTablePatterns(['/^history_[a-f0-9]+$/']);
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t) use ($gtid): void {
            if ($gtid && $sql->query('SELECT @@gtid_mode AS m')[0]['m'] !== 'ON') {
                self::markTestSkipped('需要 GTID 模式');
            }
            $old = $cdc->initialize();
            $sql->query("ALTER TABLE {$t} RENAME COLUMN n TO amount");
            $sql->query("XA START '{$t}'");
            $sql->query("INSERT INTO {$t} VALUES (1, 42)");
            $sql->query("XA END '{$t}'");
            $sql->query("XA PREPARE '{$t}'");
            try {
                $sql->query('FLUSH BINARY LOGS');
                $log = $sql->query('SHOW BINARY LOGS');
                $target = end($log);
                $sql->query("INSERT INTO {$t} VALUES (7, 8)");
            } finally {
                $sql->query("XA COMMIT '{$t}'");
            }
            $file = $target['Log_name'];
            $start = (int) $target['File_size'];
            try {
                $cdc->seekToPosition($file, $start + 1);
                self::fail('不能跳到组头内部');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::INVALID_POSITION, $error->reason);
            }
            self::assertEquals($old, $cdc->getCheckpoint());
            self::assertSame([], $cdc->getPendingXaTransactions());
            $saved = $cdc->seekToPosition($file, $start);
            self::assertSame([$file, $start], [$saved->file, $saved->position]);
            self::assertSame($gtid, $saved->gtidSet !== null);
            self::assertCount(1, $cdc->getPendingXaTransactions());
            foreach ([[7, 8], [1, 42]] as [$id, $amount]) {
                $tx = self::next(new MysqlCdc($this->config));
                self::assertSame(['id' => $id, 'amount' => $amount], $tx->getEvents()[0]->getAfter());
            }
            self::assertSame([], $cdc->getPendingXaTransactions());
        }, 'id INT PRIMARY KEY, n INT');
    }

    #[TestWith(['maxInnerEventBytes'])]
    #[TestWith(['maxUncompressedTransactionBytes'])]
    public function testOversizedCompressedRowCanResumeFromOriginalCheckpoint(string $limit): void
    {
        if (!ZstdFrame::available()) {
            self::markTestSkipped('需要支持增量解压的 ext-zstd');
        }
        $setter = 'set' . ucfirst($limit);
        $this->config->$setter(65536);
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t) use ($limit, $setter): void {
            $before = $cdc->initialize();
            $sql->query('SET SESSION binlog_transaction_compression=ON');
            $sql->query("INSERT INTO {$t} VALUES (1, REPEAT('z', 300000))");
            $logs = $sql->query('SHOW BINARY LOGS');
            $target = end($logs);
            $sql->query("INSERT INTO {$t} VALUES (2, 'next')");
            $cdc->setOnTransaction(static fn() => self::fail('超限组不能交付'));
            $cdc->setOnDisconnect(static fn() => self::fail('超限不触发重连'));
            foreach ([fn() => $cdc->rows()->current(), fn() => $cdc->subscribe(StartupMode::RESUME),
                fn() => $cdc->seekToPosition($target['Log_name'], (int) $target['File_size'])] as $read) {
                try {
                    $read();
                    self::fail('应在拼接大字段前停止');
                } catch (TransactionLimitException $e) {
                    self::assertSame($limit, $e->limitName);
                    self::assertSame(65536, $e->limit);
                    self::assertGreaterThan(300000, $e->actual);
                    self::assertSame($before->file, $e->binlogFile);
                    self::assertSame($before->position, $e->startPosition);
                    self::assertEquals($before, $cdc->getCheckpoint());
                }
            }
            $this->config->$setter(400000);
            $tx = self::next(new MysqlCdc($this->config));
            self::assertSame(str_repeat('z', 300000), $tx->getEvents()[0]->getAfter()['v']);
            self::assertSame((int) $target['File_size'], $tx->getEndPosition());
            self::assertSame('next', self::next($cdc)->getEvents()[0]->getAfter()['v']);
        }, 'id INT PRIMARY KEY, v MEDIUMTEXT');
    }

    public function testCompressedPositionAndXaAcrossRestart(): void
    {
        if (!ZstdFrame::available()) {
            self::markTestSkipped('需要支持增量解压的 ext-zstd');
        }
        $this->config->setTransactionBufferBytes(1);
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $this->config->setGtidMode($sql->query('SELECT @@gtid_mode AS m')[0]['m'] === 'ON');
            $cdc->initialize();
            $sql->query('SET SESSION binlog_transaction_compression=ON');
            $sql->query("XA START '{$t}'");
            $sql->query("INSERT INTO {$t} VALUES (1, REPEAT('A', 300000))");
            $sql->query("XA END '{$t}'");
            $sql->query("XA PREPARE '{$t}'");
            try {
                $logs = $sql->query('SHOW BINARY LOGS');
                $target = end($logs);
                $sql->query("INSERT INTO {$t} VALUES (2, REPEAT('B', 300000)), (3, 'c')");
                $logs = $sql->query('SHOW BINARY LOGS');
                $end = (int) end($logs)['File_size'];
            } finally {
                $sql->query("XA COMMIT '{$t}'");
            }
            $start = (int) $target['File_size'];
            $saved = $cdc->seekToPosition($target['Log_name'], $start);
            self::assertCount(1, $cdc->getPendingXaTransactions());
            $physical = [];
            foreach ($cdc->events() as $event) {
                if ($event->nextPosition > $start) {
                    if ($event->type === EventType::GTID || $event->type === EventType::GTID_TAGGED) {
                        $id = $event->data->identifier();
                    }
                    $physical[] = $event->type;
                }
                if ($event->nextPosition >= $end) {
                    break;
                }
            }
            self::assertCount(2, $physical);
            self::assertSame(EventType::TRANSACTION_PAYLOAD, $physical[1]);
            if (isset($id)) {
                self::assertEquals($saved, $cdc->seekToGtid($id));
            }
            $cdc->setOnTransaction(static function (Transaction $current) use ($cdc, &$tx, $end, $start): void {
                $tx = $current;
                self::assertSame(2, $cdc->getState()->getReceivedEvents());
                self::assertSame($end - $start, $cdc->getState()->getReceivedBytes());
                $cdc->stop();
            })->subscribe(StartupMode::RESUME);
            self::assertSame($end - $start, $tx->getBinlogBytes());
            self::assertSame(2, $tx->getEventCount());
            self::assertSame(str_repeat('B', 300000), $tx->getEvents()[0]->getAfter()['v']);
            $xa = self::next(new MysqlCdc($this->config));
            self::assertSame(str_repeat('A', 300000), $xa->getEvents()[0]->getAfter()['v']);
            self::assertSame([], $cdc->getPendingXaTransactions());
        }, 'id INT PRIMARY KEY, v MEDIUMTEXT');
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testPartialJsonWithMultipleColumnsAndSql(bool $compress): void
    {
        if ($compress && !ZstdFrame::available()) {
            self::markTestSkipped('需要支持增量解压的 ext-zstd');
        }
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t) use ($compress): void {
            $sql->query("INSERT INTO {$t} VALUES (1, JSON_OBJECT('age',20,'big',18446744073709551615,
                'amount',CAST('123.450' AS DECIMAL(12,3)),'extra',REPEAT('x',5000),'a.b',JSON_ARRAY(1,3)),
                JSON_ARRAY(1,2,3), JSON_OBJECT('name', REPEAT('y',5000)))");
            $cdc->initialize();
            $sql->query("SET SESSION binlog_row_value_options='PARTIAL_JSON'");
            $sql->query('SET SESSION binlog_transaction_compression=' . ($compress ? 'ON' : 'OFF'));
            $sql->query("UPDATE {$t} SET a=JSON_SET(a,'$.age',21,'$.\"a.b\"[1]',4),
                b=JSON_ARRAY(99), c=JSON_SET(c,'$.age',21) WHERE id=1");
            foreach ($cdc->rows() as $row) {
                self::assertSame(EventType::PARTIAL_UPDATE_ROWS, $row->event->type);
                self::assertSame($compress, $row->event->payloadLast !== null);
                break;
            }
            $tx = self::next($cdc);
            $change = $tx->getEvents()[0];
            $before = $change->getBefore();
            $after = $change->getAfter();
            self::assertStringContainsString('"age":20', $before['a']);
            self::assertStringContainsString('"amount":123.450', $after['a']);
            self::assertStringContainsString('"big":18446744073709551615', $after['a']);
            self::assertSame(str_replace(['"age":20', '[1,3]'], ['"age":21', '[1,4]'], $before['a']), $after['a']);
            self::assertSame('[99]', $after['b']);
            self::assertStringContainsString('"age":21', $after['c']);
            self::assertContains(strtoupper(bin2hex($after['a'])), $change->toSql()->parameters);
            $reverse = $tx->toBackEvents()[0];
            self::assertSame($before, $reverse->getAfter());
            self::assertContains(strtoupper(bin2hex($before['a'])), $reverse->toSql()->parameters);
            $sql->query($reverse->toSql()->toPlainText());
            $restored = self::next(new MysqlCdc($this->config))->getEvents()[0];
            // 现有 SQL 以 JSON 文本回写，MySQL 在 CAST 时将该定点值的尾零规范化。
            $expected = $before;
            $expected['a'] = str_replace('"amount":123.450', '"amount":123.45', $expected['a']);
            self::assertSame($expected, $restored->getAfter());
        }, 'id INT PRIMARY KEY, a JSON, b JSON, c JSON');
    }

    public function testPartialJsonWithoutOldDocumentPreservesCheckpoint(): void
    {
        $this->config->setAllowPartialRowImages(true);
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $sql->query("INSERT INTO {$t} VALUES (1, JSON_OBJECT('age',20,'padding',REPEAT('x',2048)))");
            $before = $cdc->initialize();
            $sql->query("SET SESSION binlog_row_value_options='PARTIAL_JSON', SESSION binlog_row_image='MINIMAL'");
            $sql->query("UPDATE {$t} SET doc=JSON_SET(doc,'$.age',21) WHERE id=1");
            try {
                self::next($cdc);
                self::fail('不能拿最新数据补旧 JSON');
            } catch (BinlogException $error) {
                self::assertStringContainsString('缺少完整旧值', $error->getMessage());
                self::assertEquals($before, $cdc->getCheckpoint());
            }
        }, 'id INT PRIMARY KEY, doc JSON');
    }

    public function testAutoDoesNotExposeStreamBeforeSavingInitialCheckpoint(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $db = new PDO('sqlite:' . $this->config->getSqlitePath());
            $db->exec('CREATE TABLE cdc_schema (conflict INT)');
            try {
                $cdc->events()->current();
                self::fail('初始断点未落盘时不能交付事件');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
            }
            self::assertNull($cdc->getCheckpoint());
            $db->exec('DROP TABLE cdc_schema');
            $stream = $cdc->events();
            self::assertSame(EventType::ROTATE, $stream->current()->type);
            $initial = $cdc->getCheckpoint();
            self::assertNotNull($initial);
            $sql->query("INSERT INTO {$t} VALUES (900001)");
            $stream->next();
            self::assertSame(EventType::FORMAT_DESCRIPTION, $stream->current()->type);
            $stream->next();
            self::assertContains($stream->current()->type, [EventType::GTID, EventType::ANONYMOUS_GTID]);
            unset($stream);
            self::assertEquals($initial, $cdc->getCheckpoint());
            self::assertSame(['id' => 900001], self::next($cdc)->getEvents()[0]->getAfter());
        }, 'id INT PRIMARY KEY');
    }

    public function testDirectAutoSubscribeStartsAtFirstNewTransaction(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $sql->query("INSERT INTO {$t} VALUES (900000)");
            $error = null;
            Coroutine::create(static function () use ($cdc, $sql, $t, &$error): void {
                try {
                    $deadline = microtime(true) + 10;
                    while ($cdc->getCheckpoint() === null && microtime(true) < $deadline) {
                        Coroutine::sleep(0.01);
                    }
                    self::assertNotNull($cdc->getCheckpoint());
                    $sql->query("INSERT INTO {$t} VALUES (900001)");
                } catch (\Throwable $e) {
                    $error = $e;
                    $cdc->stop();
                }
            });
            $ids = [];
            $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$ids): void {
                $ids[] = $tx->getEvents()[0]->getAfter()['id'];
                $cdc->stop();
            })->subscribe();
            if ($error !== null) {
                throw $error;
            }
            self::assertSame([900001], $ids);
            $sql->query("INSERT INTO {$t} VALUES (900002)");
            self::assertSame(['id' => 900002], self::next($cdc)->getEvents()[0]->getAfter());
        }, 'id INT PRIMARY KEY');
    }

    /** Maxwell test_1j，增加默认列再删除，原有记录的镜像应使用事件当时的列序。 */
    public function testMaxwellColumnChanges(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $cdc->initialize();
            $sql->query("INSERT INTO {$t} (textcol) VALUES ('test_col_1'),('test_col_2')");
            $sql->query("ALTER TABLE {$t} ADD datecol DATETIME AFTER id");
            $sql->query("INSERT INTO {$t} (textcol,datecol) VALUES ('test_col_2','1979-10-01 00:00:00')");
            $sql->query("UPDATE {$t} SET textcol='test_col_5' WHERE id=1");
            $sql->query("UPDATE {$t} SET datecol='1979-10-01 00:00:00' WHERE id=1");
            $sql->query("ALTER TABLE {$t} ADD dummycol MEDIUMINT DEFAULT 10 AFTER id");
            $sql->query("UPDATE {$t} SET dummycol=5 WHERE id=1");
            $sql->query("ALTER TABLE {$t} DROP dummycol");
            $sql->query("UPDATE {$t} SET datecol='1970-01-01 00:00:00' WHERE id=1");
            $sql->query("DELETE FROM {$t} ORDER BY id");
            $rows = [];
            foreach ($cdc->rows() as $row) {
                $rows[] = [$row->before, $row->after];
                if (count($rows) === 10) {
                    break;
                }
            }
            $first = ['id' => 1, 'datecol' => null, 'textcol' => 'test_col_1'];
            $second = ['id' => 2, 'datecol' => null, 'textcol' => 'test_col_2'];
            $third = ['id' => 3, 'datecol' => '1979-10-01 00:00:00', 'textcol' => 'test_col_2'];
            $text = array_replace($first, ['textcol' => 'test_col_5']);
            $date = array_replace($text, ['datecol' => $third['datecol']]);
            $last = array_replace($date, ['datecol' => '1970-01-01 00:00:00']);
            self::assertSame([
                [null, ['id' => 1, 'textcol' => 'test_col_1']], [null, ['id' => 2, 'textcol' => 'test_col_2']],
                [null, $third], [$first, $text], [$text, $date],
                [['id' => 1, 'dummycol' => 10] + $date, ['id' => 1, 'dummycol' => 5] + $date],
                [$date, $last], [$last, null], [$second, null], [$third, null],
            ], $rows);
        }, 'id BIGINT AUTO_INCREMENT PRIMARY KEY, textcol MEDIUMTEXT CHARACTER SET utf8');
    }

    #[TestWith(['COMMIT'])]
    #[TestWith(['ROLLBACK'])]
    public function testMixedFieldsAcrossReorderAndXaRestart(string $decision): void
    {
        $columns = "id INT PRIMARY KEY, d DOUBLE, f FLOAT, j JSON, u BIGINT UNSIGNED, b VARBINARY(8),
            n DECIMAL(20,5), s SET('a','b'), v INT NULL";
        $original = ini_set('serialize_precision', '6');
        try {
            $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t) use ($decision): void {
                $cdc->initialize();
                $sql->query("INSERT INTO {$t} VALUES (1,1.2345678901234567e0,1.2,
                    '{\"x\":1.2345678901234567,\"y\":\"long value\"}',18446744073709551615,X'000100FF',
                    -123456789.01230,'b,a',NULL)");
                $before = ['id' => 1, 'd' => 1.2345678901234567, 'f' => unpack('g', pack('g', 1.2))[1],
                    'j' => '{"x":1.2345678901234567,"y":"long value"}', 'u' => '18446744073709551615',
                    'b' => "\0\1\0\xff", 'n' => '-123456789.01230', 's' => 'a,b', 'v' => null];
                self::assertSame($before, $cdc->rows()->current()->after);
                self::assertSame($before, self::next($cdc)->getEvents()[0]->getAfter());

                $sql->query("ALTER TABLE {$t} CHANGE d amount DOUBLE AFTER n");
                self::assertTrue(self::next($cdc)->isDdl());
                $reordered = $before;
                unset($reordered['d'], $reordered['s'], $reordered['v']);
                $reordered += ['amount' => $before['d'], 's' => 'a,b', 'v' => null];
                $sql->query("UPDATE {$t} SET j=JSON_SET(j,'$.y','x') WHERE id=1");
                $updated = $reordered;
                $updated['j'] = '{"x":1.2345678901234567,"y":"x"}';
                $change = self::next(new MysqlCdc($this->config))->getEvents()[0];
                self::assertSame($reordered, $change->getBefore());
                self::assertSame($updated, $change->getAfter());
                self::assertSame(['j'], $change->getChangedColumns());

                $sql->query("XA START '{$t}'");
                $sql->query("UPDATE {$t} SET amount=-1.2345678901234567e0,f=NULL,v=9 WHERE id=1");
                $sql->query("XA END '{$t}'");
                $sql->query("XA PREPARE '{$t}'");
                try {
                    $sql->query("INSERT INTO {$t} (id) VALUES (2)");
                    self::assertSame(2, self::next($cdc)->getEvents()[0]->getAfter()['id']);
                    self::assertCount(1, $cdc->getPendingXaTransactions());
                } finally {
                    $sql->query("XA {$decision} '{$t}'");
                }
                $restart = new MysqlCdc($this->config);
                $tx = self::next($restart);
                self::assertTrue($tx->isXa());
                self::assertSame($decision === 'COMMIT', $tx->isCommitted());
                self::assertCount(1, $tx->getEvents());
                $event = $tx->getEvents()[0];
                self::assertSame($updated, $event->getBefore());
                $updated['amount'] = -$before['d'];
                $updated['f'] = null;
                $updated['v'] = 9;
                self::assertSame($updated, $event->getAfter());
                self::assertSame([], $restart->getPendingXaTransactions());
                self::assertSame($tx->getEndPosition(), $restart->getCheckpoint()->position);
            }, $columns);
        } finally {
            ini_set('serialize_precision', $original);
        }
    }

    /** Maxwell test_minimal，缺列、显式 NULL 和第二个位图字节。 */
    public function testMaxwellMinimalImages(): void
    {
        $this->config->setAllowPartialRowImages(true);
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $cdc->initialize();
            $sql->query('SET SESSION binlog_row_image=MINIMAL');
            $sql->query("INSERT INTO {$t} (id,a,b,i1,i2) VALUES (1,'avalue',NULL,555,777),(2,'avalue2','bvalue2',NULL,NULL)");
            $sql->query("UPDATE {$t} SET a='avalue3' WHERE id=2");
            $sql->query("UPDATE {$t} SET i3=444,i10=9 WHERE i1=555");
            $sql->query("UPDATE {$t} SET i10=NULL WHERE id=1");
            $rows = self::next($cdc)->getEvents();
            self::assertCount(2, $rows);
            self::assertSame(777, $rows[0]->getAfter()['i2']);
            self::assertSame('bvalue2', $rows[1]->getAfter()['b']);
            foreach ([[2, ['a' => 'avalue3']], [1, ['i3' => 444, 'i10' => 9]], [1, ['i10' => null]]] as [$id, $values]) {
                $event = self::next($cdc)->getEvents()[0];
                self::assertSame(['id' => $id], $event->getBefore());
                self::assertSame($values, $event->getAfter());
            }
        }, 'id INT PRIMARY KEY, a TEXT, b TEXT, i1 INT, i2 INT, i3 INT, i4 INT, i5 INT,
            i6 INT, i7 INT, i8 INT, i9 INT, i10 INT');
    }

    public function testBitLiteralMembersSurviveCreateAlterAndRestart(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $cdc->initialize();
            $sql->query("CREATE TABLE {$t} (id INT PRIMARY KEY,
                e ENUM(B'1100001',0b01100010) CHARACTER SET binary,
                s SET(b'0000000001100001',0b01100010) CHARACTER SET binary)");
            $sql->query("INSERT INTO {$t} VALUES (1,1,3)");
            $sql->query("ALTER TABLE {$t} MODIFY e ENUM(B'1100001',0b01100010,b'11101001') CHARACTER SET binary");
            $sql->query("INSERT INTO {$t} VALUES (2,3,1)");
            self::assertTrue(self::next($cdc)->isDdl());
            $first = self::next(new MysqlCdc($this->config))->getEvents()[0];
            self::assertSame(['id' => 1, 'e' => 'a', 's' => "\0a,b"], $first->getAfter());
            self::assertTrue(self::next($cdc)->isDdl());
            $second = self::next(new MysqlCdc($this->config))->getEvents()[0];
            self::assertSame(['id' => 2, 'e' => "\xe9", 's' => "\0a"], $second->getAfter());
            $saved = $cdc->getCheckpoint();
            $fresh = $cdc->reset();
            self::assertSame(array_column($fresh->tables[$t], 'COLUMN_TYPE'), array_column($saved->tables[$t], 'COLUMN_TYPE'));
        }, null);
    }

    public function testNamesAndMembersSurviveRestartAndReorder(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $this->config->setCharset('latin1');
            $cdc->initialize();
            self::assertSame('latin1', $this->config->getCharset());
            $sql->query("INSERT INTO {$t} VALUES (1,37,8,1,1,3)");
            $sql->query("ALTER TABLE {$t} RENAME COLUMN état TO status, RENAME INDEX étape TO new_ix");
            $sql->query("ALTER TABLE {$t} MODIFY status INT AFTER id");
            $sql->query("INSERT INTO {$t} VALUES (2,80,370,2,2,1)");
            $first = self::next($cdc)->getEvents()[0];
            self::assertSame(['id'=>1, '金额'=>37, 'État'=>8, 'e'=>'春', 'v'=>'é', 's'=>'é,ö'], $first->getAfter());
            self::assertTrue($first->isAfterImageComplete());
            self::assertFalse($first->isBeforeImageComplete());
            self::assertTrue(self::next($cdc)->isDdl());
            self::assertTrue(self::next($cdc)->isDdl());
            $event = self::next(new MysqlCdc($this->config))->getEvents()[0];
            self::assertSame(['id'=>2, 'status'=>80, '金额'=>370, 'e'=>'秋', 'v'=>'ö', 's'=>'é'], $event->getAfter());
            self::assertContains('status', $event->getSchema()->getColumnNames());
        });
    }

    /** 分别在 binlog_row_metadata=MINIMAL 和 FULL 的实例上执行。 */
    public function testBinaryConversionMatchesSnapshotAndRestart(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $cdc->initialize();
            $sql->query("INSERT INTO {$t} VALUES (1,2,3,1,3)");
            $sql->query("ALTER TABLE {$t} CONVERT TO CHARACTER SET binary");
            $sql->query("INSERT INTO {$t} VALUES (2,2,3,1,3)");
            $first = self::next($cdc)->getEvents()[0];
            self::assertSame(['id' => 1, 'e' => 'é', 's' => "a,\u{00c3}\u{00a9}", 'u' => 'é', 'b' => "\0,é"],
                $first->getAfter());
            $ddl = self::next($cdc);
            self::assertTrue($ddl->isDdl());
            $saved = $cdc->getCheckpoint();
            self::assertSame($ddl->getEndPosition(), $saved->position);
            $row = self::next(new MysqlCdc($this->config))->getEvents()[0]->getAfter();
            self::assertSame(2, $row['id']);
            unset($row['id']);
            $expected = ['e' => 'e9', 's' => '612cc3a9', 'u' => 'c3a9', 'b' => '002cc3a9'];
            self::assertSame($expected, array_map('bin2hex', $row));
            $source = $sql->query("SELECT HEX(e) e, HEX(s) s, HEX(u) u, HEX(b) b FROM {$t} ORDER BY id");
            self::assertCount(2, $source);
            foreach ($source as $item) {
                self::assertSame($expected, array_map('strtolower', $item));
            }
            $fresh = $cdc->reset();
            self::assertSame(array_column($fresh->tables[$t], 'COLUMN_TYPE'), array_column($saved->tables[$t], 'COLUMN_TYPE'));
            self::assertSame([null, 'binary', 'binary', 'binary', 'binary'], array_column($fresh->tables[$t], 'CHARACTER_SET_NAME'));
            $sql->query("INSERT INTO {$t} VALUES (3,2,3,1,3)");
            $after = self::next($cdc)->getEvents()[0]->getAfter();
            self::assertSame(['id' => 3] + $row, $after);
        }, "id INT PRIMARY KEY,
            e ENUM(X'61',X'E9') CHARACTER SET latin1,
            s SET(X'61',X'C3A9') CHARACTER SET latin1,
            u ENUM(X'C3A9') CHARACTER SET utf8mb4,
            b SET(X'00',X'C3A9') CHARACTER SET binary");
    }

    public function testBinaryDictionaryAndPreparedXaShareMemberBytes(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $start = $cdc->initialize();
            self::assertSame(['int', "enum(X'61',X'e9')", "set(X'00',X'c3a9')"],
                array_column($start->tables[$t], 'COLUMN_TYPE'));
            $sql->query("XA START '{$t}'");
            $sql->query("INSERT INTO {$t} VALUES (1,2,3)");
            $sql->query("XA END '{$t}'");
            $sql->query("XA PREPARE '{$t}'");
            try {
                // 中间提交的标记行使第一次订阅停在 PREPARE 之后。
                $sql->query("INSERT INTO {$t} VALUES (2,1,1)");
                self::assertSame(2, self::next($cdc)->getEvents()[0]->getAfter()['id']);
                self::assertCount(1, $cdc->getPendingXaTransactions());
            } finally {
                $sql->query("XA COMMIT '{$t}'");
            }
            $restart = new MysqlCdc($this->config);
            $tx = self::next($restart);
            self::assertTrue($tx->isXa());
            self::assertSame(['id' => 1, 'e' => "\xe9", 's' => "\0,\xc3\xa9"], $tx->getEvents()[0]->getAfter());
            self::assertSame([], $restart->getPendingXaTransactions());
            self::assertSame($tx->getEndPosition(), $restart->getCheckpoint()->position);
        }, "id INT PRIMARY KEY, e ENUM(X'61',X'E9') CHARACTER SET binary, s SET(X'00',X'C3A9') CHARACTER SET binary");
    }

    public function testEnumAndSetMembersAcrossColumnCharsets(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $labels = ['utf16' => 'é', 'utf16le' => 'é', 'ucs2' => 'é', 'utf32' => 'é',
                'ujis' => '日', 'koi8r' => 'Я', 'koi8u' => 'Ї', 'utf8mb4' => 'é'];
            $definitions = [];
            $expected = ['id' => 7];
            foreach ($labels as $charset => $label) {
                foreach (['ENUM', 'SET'] as $kind) {
                    $column = strtolower($kind) . '_' . $charset;
                    $definitions[] = "ADD COLUMN {$column} {$kind}('{$label}') CHARACTER SET {$charset}";
                    $expected[$column] = $label;
                }
            }
            $sql->query("ALTER TABLE {$t} " . implode(', ', $definitions));
            $cdc->initialize();
            $names = implode(', ', array_keys($expected));
            $sql->query("INSERT INTO {$t} ({$names}) VALUES (7" . str_repeat(', 1', count($definitions)) . ')');
            $tx = self::next($cdc);
            self::assertCount(1, $tx->getEvents());
            $after = $tx->getEvents()[0]->getAfter();
            self::assertSame($expected, array_intersect_key($after, $expected));
            self::assertSame($tx->getEndPosition(), $cdc->getCheckpoint()->position);
        });
    }

    public function testIncompleteUpdateCannotAcknowledgeByDefault(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $sql->query("INSERT INTO {$t} VALUES (1,37,8,1,1,3)");
            $initial = $cdc->initialize();
            $sql->query('SET SESSION binlog_row_image=MINIMAL');
            $sql->query("UPDATE {$t} SET 金额=22 WHERE id=1");
            try {
                self::next($cdc);
                self::fail('默认必须拒绝部分行镜像');
            } catch (BinlogException $error) {
                self::assertStringContainsString('行镜像不完整', $error->getMessage());
            }
            self::assertEquals($initial, $cdc->getCheckpoint());
            $this->config->setAllowPartialRowImages(true);
            $event = self::next($cdc)->getEvents()[0];
            self::assertFalse($event->isBeforeImageComplete());
            self::assertFalse($event->isAfterImageComplete());
            self::assertSame(['id'=>1], $event->getBefore());
            self::assertSame(['金额'=>22], $event->getAfter());
            self::assertSame(['金额'], $event->getChangedColumns());
        });
    }

    public function testConcurrentDmlReplaysFromWindowStartButDdlStopsCapture(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $initial = $cdc->initialize();
            $status = version_compare($sql->query('SELECT VERSION() AS v')[0]['v'], '8.4', '>=')
                ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
            $sql->query("INSERT INTO {$t} VALUES (1,37,8,1,1,3)");
            $sql->query("UPDATE {$t} SET 金额=38 WHERE id=1");
            $end = (int) $sql->query($status)[0]['Position'];
            $scanner = new BinlogScanner($this->config, $initial->serverUuid);
            $verify = static fn(int $limit) => SchemaVerifier::verifySchema($initial, [], $initial->file, $initial->position,
                $scanner->range($initial, $initial->file, $limit, DecodeMode::SCHEMA));
            $verify($end);
            $sql->query("ALTER TABLE {$t} ADD note TEXT");
            try {
                $verify((int) $sql->query($status)[0]['Position']);
                self::fail('不能发布跨 DDL 的首次快照');
            } catch (BootstrapException $error) {
                self::assertStringContainsString('DDL', $error->getMessage());
            }
            self::assertEquals($initial, $cdc->getCheckpoint());
            self::assertSame(37, self::next($cdc)->getEvents()[0]->getAfter()['金额']);
            self::assertSame(38, self::next($cdc)->getEvents()[0]->getAfter()['金额']);
            self::assertTrue(self::next($cdc)->isDdl());
        });
    }

    public function testDeclaredLimitAppliesToConsumptionButNotSeekTarget(): void
    {
        $this->config->setMaxTransactionBytes(1024);
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $cdc->initialize();
            $sql->query("INSERT INTO {$t} VALUES (1, 'small')");
            $logs = $sql->query('SHOW BINARY LOGS');
            $target = end($logs);
            $sql->query("INSERT INTO {$t} VALUES (2, REPEAT('x', 8192))");
            $saved = $cdc->seekToPosition($target['Log_name'], (int) $target['File_size']);
            try {
                self::next($cdc);
                self::fail('正式消费应在组头拒绝大事务');
            } catch (TransactionLimitException $error) {
                self::assertTrue($error->declared);
                self::assertSame($saved->position, $error->startPosition);
                self::assertGreaterThan(8192, $error->actual);
                self::assertEquals($saved, $cdc->getCheckpoint());
            }
            $this->config->setMaxTransactionBytes($error->actual);
            $tx = self::next(new MysqlCdc($this->config));
            self::assertSame($error->actual, $tx->getBinlogBytes());
            self::assertSame(['id' => 2, 'v' => str_repeat('x', 8192)], $tx->getEvents()[0]->getAfter());
        }, 'id INT PRIMARY KEY, v TEXT');
    }

    /** S428。用真实日志同时验证同类型列换序、正式库写入范围和发布失败重试。 */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testSeekPublishesOnlyReorderedTable(bool $gtid): void
    {
        $this->config->setGtidMode($gtid);
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t) use ($gtid): void {
            if ($gtid && $sql->query('SELECT @@gtid_mode AS mode')[0]['mode'] !== 'ON') {
                self::markTestSkipped('需要 GTID');
            }
            $sql->query("CREATE TABLE {$t}_fixed (id INT PRIMARY KEY)");
            try {
                $old = $cdc->initialize();
                $db = new PDO('sqlite:' . $this->config->getSqlitePath());
                $db->exec("CREATE TABLE touched (name TEXT);
                    CREATE TRIGGER same_count BEFORE UPDATE OF schema_json ON cdc_checkpoint
                    BEGIN SELECT RAISE(ABORT,'不应改写结构头'); END;
                    CREATE TRIGGER fail_publish BEFORE UPDATE ON cdc_schema
                    BEGIN SELECT RAISE(ABORT,'模拟定义发布失败'); END");
                foreach (['INSERT' => 'new', 'UPDATE' => 'new', 'DELETE' => 'old'] as $op => $row) {
                    $db->exec("CREATE TRIGGER track_{$op} AFTER {$op} ON cdc_schema
                        BEGIN INSERT INTO touched VALUES ({$row}.table_name); END");
                }
                $sql->query("ALTER TABLE {$t} ADD INDEX ix(code(08)), ALGORITHM=INPLACE, LOCK=NONE");
                $sql->query("ALTER TABLE {$t} RENAME COLUMN a TO left_n");
                $sql->query("ALTER TABLE {$t} CHANGE b right_n INT AFTER id");
                $logs = $sql->query('SHOW BINARY LOGS');
                $target = end($logs);
                $start = (int) $target['File_size'];
                $sql->query("INSERT INTO {$t}(id,left_n,right_n,code) VALUES(7,11,29,'cdc')");
                if ($gtid) {
                    foreach ($cdc->events(StartupMode::RESUME) as $raw) {
                        if ($raw->type === EventType::GTID && $raw->startPosition() === $start) {
                            $id = $raw->data->identifier();
                            break;
                        }
                    }
                    self::assertNotEmpty($id);
                    $seek = static fn(MysqlCdc $reader) => $reader->seekToGtid($id);
                } else {
                    $seek = static fn(MysqlCdc $reader) => $reader->seekToPosition($target['Log_name'], $start);
                }
                try {
                    $seek($cdc);
                    self::fail('发布失败不能确认跳转');
                } catch (CheckpointException $error) {
                    self::assertSame(CheckpointError::STORAGE_ERROR, $error->reason);
                }
                self::assertEquals($old, (new MysqlCdc($this->config))->getCheckpoint());
                $db->exec('DROP TRIGGER fail_publish');
                $next = $seek(new MysqlCdc($this->config));
                self::assertSame([$t], $db->query('SELECT name FROM touched')->fetchAll(PDO::FETCH_COLUMN));
                self::assertSame($start, $next->position);
                self::assertSame(['id', 'right_n', 'left_n', 'code'], array_column($next->tables[$t], 'COLUMN_NAME'));
                self::assertSame($old->tables[$t . '_fixed'], $next->tables[$t . '_fixed']);
                $reader = new MysqlCdc($this->config);
                self::assertEquals($next, $reader->getCheckpoint());
                $row = self::next($reader)->getEvents()[0];
                self::assertSame(['id' => 7, 'right_n' => 29, 'left_n' => 11, 'code' => 'cdc'], $row->getAfter());
                self::assertSame([7, 29, 11, '636463'], $row->toSql()->parameters);
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$t}_fixed");
            }
        }, 'id INT PRIMARY KEY, a INT, b INT, code VARCHAR(20)');
    }

    /** S429。即便没有基表增量，工作库的视图名也必须发布到下一次恢复。 */
    public function testHeaderOnlySeekProtectsConditionalCreate(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $v = $t . '_report';
            try {
                $old = $cdc->initialize();
                $db = new PDO('sqlite:' . $this->config->getSqlitePath());
                foreach (['INSERT', 'UPDATE', 'DELETE'] as $op) {
                    $db->exec("CREATE TRIGGER reject_{$op} BEFORE {$op} ON cdc_schema
                        BEGIN SELECT RAISE(ABORT,'视图不能改写基表'); END");
                }
                $sql->query("CREATE VIEW {$v} AS SELECT 1 AS n");
                $logs = $sql->query('SHOW BINARY LOGS');
                $start = end($logs);
                $sql->query("CREATE TABLE IF NOT EXISTS {$v}(dummy INT)");
                $sql->query("DROP VIEW {$v}");
                $sql->query("CREATE TABLE IF NOT EXISTS {$v}(id INT)");
                $logs = $sql->query('SHOW BINARY LOGS');
                $target = end($logs);
                $sql->query("INSERT INTO {$v} VALUES(7)");
                $header = $cdc->seekToPosition($start['Log_name'], (int) $start['File_size']);
                self::assertTrue($header->schemaMetadata['views'][$v]);
                self::assertSame($old->tables, $header->tables);
                foreach (['INSERT', 'UPDATE', 'DELETE'] as $op) {
                    $db->exec("DROP TRIGGER reject_{$op}");
                }
                $reader = new MysqlCdc($this->config);
                self::assertEquals($header, $reader->getCheckpoint());
                $next = $reader->seekToPosition($target['Log_name'], (int) $target['File_size']);
                self::assertArrayNotHasKey($v, $next->schemaMetadata['views'] ?? []);
                $reader = new MysqlCdc($this->config);
                self::assertEquals($next, $reader->getCheckpoint());
                self::assertSame(['id' => 7], self::next($reader)->getEvents()[0]->getAfter());
            } finally {
                $sql->query("DROP VIEW IF EXISTS {$v}");
                $sql->query("DROP TABLE IF EXISTS {$v}");
            }
        }, 'id INT PRIMARY KEY');
    }

    public function testSecondaryIndexesOnlyMovePositionUntilMixedAlter(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $old = $cdc->initialize();
            $db = new PDO('sqlite:' . $this->config->getSqlitePath());
            $db->exec("CREATE TRIGGER reject_header BEFORE UPDATE OF schema_json ON cdc_checkpoint
                BEGIN SELECT RAISE(ABORT,'纯索引变更不应写入结构'); END");
            $sql->query("ALTER TABLE {$t} ADD INDEX k(n)");
            $event = self::next($cdc)->getDdlEvents()[0];
            self::assertFalse($event->getSchemaChanges()[0]->hasStructureChange());
            self::assertCount(1, $event->getDdlOperations());

            $sql->query("ALTER TABLE {$t} RENAME INDEX k TO k2");
            $logs = $sql->query('SHOW BINARY LOGS');
            $target = end($logs);
            $sql->query("ALTER TABLE {$t} DROP INDEX k2, ADD COLUMN amount INT FIRST");
            $sql->query("INSERT INTO {$t} VALUES (12, 1, 9)");
            $saved = $cdc->seekToPosition($target['Log_name'], (int) $target['File_size']);
            self::assertSame($old->tables, $saved->tables);
            self::assertSame((int) $target['File_size'], $saved->position);
            $db->exec('DROP TRIGGER reject_header');
            self::assertTrue(self::next($cdc)->getDdlEvents()[0]->getSchemaChanges()[0]->hasStructureChange());
            $row = self::next(new MysqlCdc($this->config))->getEvents()[0];
            self::assertSame(['amount' => 12, 'id' => 1, 'n' => 9], $row->getAfter());
        }, 'id INT PRIMARY KEY, n INT');
    }

    public function testOptionalCreateWithCascadeDoesNotChangeExistingTable(): void
    {
        $this->config->setCheckCascadingForeignKeys(true);
        $this->withTable(static function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $initial = $cdc->initialize();
            $sql->query("CREATE TABLE IF NOT EXISTS {$t} (id INT PRIMARY KEY, parent INT,
                FOREIGN KEY(parent) REFERENCES {$t}(id) ON DELETE CASCADE)");
            $sql->query("INSERT INTO {$t} VALUES (1)");
            $ddl = self::next($cdc);
            self::assertTrue($ddl->isDdl());
            self::assertStringContainsString('ON DELETE CASCADE', $ddl->getDdlEvents()[0]->getSql());
            self::assertSame($initial->tables, $cdc->getCheckpoint()->tables);
            self::assertSame($ddl->getEndPosition(), $cdc->getCheckpoint()->position);
            self::assertSame(['id' => 1], self::next($cdc)->getEvents()[0]->getAfter());
        }, 'id INT PRIMARY KEY');
    }

    public function testCascadingForeignKeyCheckDoesNotReplaceOldCheckpoint(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $this->config->setCheckCascadingForeignKeys(true);
            $saved = $cdc->initialize();
            $sql->query("CREATE TABLE {$t}_child (id INT PRIMARY KEY, parent INT,
                FOREIGN KEY(parent) REFERENCES {$t}(id) ON DELETE CASCADE)");
            try {
                $cdc->reset();
                self::fail('必须报告级联外键');
            } catch (BootstrapException $error) {
                self::assertStringContainsString('级联外键', $error->getMessage());
                self::assertEquals($saved, $cdc->getCheckpoint());
            } finally {
                $sql->query("DROP TABLE {$t}_child");
            }
        });
    }

    public function testResumeReadsOnlyRowsAfterLastCommit(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $cdc->initialize();
            $sql->query("INSERT INTO {$t} VALUES (1,37,8,1,1,3)");
            $first = self::next($cdc);
            $sql->query("INSERT INTO {$t} VALUES (2,38,9,2,2,1)");
            $start = $cdc->initialize(StartupMode::RESUME);
            self::assertSame($first->getEndPosition(), $start->position);
            $next = self::next($cdc);
            self::assertSame(2, $next->getEvents()[0]->getAfter()['id']);
            self::assertSame($next->getEndPosition(), $cdc->getCheckpoint()->position);
        });
    }
}
