<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\MysqlCdc;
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

    private static function next(MysqlCdc $cdc): Transaction
    {
        $cdc->subscribe(static function (Transaction $tx) use ($cdc, &$received): void {
            $received = $tx;
            $cdc->stop();
        }, StartupMode::RESUME);
        return $received;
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
            $cdc->subscribe(static function (Transaction $tx) use ($cdc, &$ids): void {
                $ids[] = $tx->getEvents()[0]->getAfter()['id'];
                $cdc->stop();
            });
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
            self::assertSame(['status'], $event->getSchema()->getIndexes()['new_ix']['columns']);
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

    public function testConcurrentDmlPreservesInitialDigestButDdlStopsCapture(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $initial = $cdc->initialize();
            $status = version_compare($sql->query('SELECT VERSION() AS v')[0]['v'], '8.4', '>=')
                ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
            $sql->query("INSERT INTO {$t} VALUES (1,37,8,1,1,3)");
            $sql->query("UPDATE {$t} SET 金额=38 WHERE id=1");
            $end = (int) $sql->query($status)[0]['Position'];
            $reader = new ReplicationConnection($this->config);
            self::assertSame($initial->historyDigest, $reader->inspect(
                $initial->serverUuid, $initial->file, $initial->position, $end));
            $sql->query("ALTER TABLE {$t} ADD note TEXT");
            try {
                $reader->inspect($initial->serverUuid, $initial->file, $initial->position,
                    (int) $sql->query($status)[0]['Position']);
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

    public function testValidDigestWithChangedLastDigitCannotResume(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $initial = $cdc->initialize();
            $sql->query("INSERT INTO {$t} VALUES (9,37,8,1,1,3)");
            $db = new PDO('sqlite:' . $this->config->getSqlitePath());
            $update = $db->prepare('UPDATE cdc_checkpoint SET history_digest=?');
            $changed = $initial->historyDigest;
            $changed[-1] = $changed[-1] === '0' ? '1' : '0';
            $update->execute([$changed]);
            self::assertSame($changed, $cdc->getCheckpoint()->historyDigest);
            try {
                $cdc->subscribe(static fn() => self::fail('摘要不符不能交付'), StartupMode::RESUME);
                self::fail('应拒绝恢复');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
            }
            self::assertSame($changed, $cdc->getCheckpoint()->historyDigest);
            $update->execute([$initial->historyDigest]);
            self::assertSame(9, self::next($cdc)->getEvents()[0]->getAfter()['id']);
        });
    }

    public function testReusedPositionStopsBeforeAnyCallback(): void
    {
        $this->withTable(function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $initial = $cdc->initialize();
            $sql->query("INSERT INTO {$t} VALUES (1,37,8,1,1,3)");
            self::next($cdc);
            $sql->query("INSERT INTO {$t} VALUES (2,38,9,2,2,1)");
            $db = new PDO('sqlite:' . $this->config->getSqlitePath());
            $db->prepare('UPDATE cdc_checkpoint SET binlog_position=?')->execute([$initial->position]);
            foreach ([true, false] as $initialize) {
                try {
                    if ($initialize) {
                        $cdc->initialize(StartupMode::RESUME);
                    } else {
                        $cdc->subscribe(static fn() => self::fail('错误历史不得交付'));
                    }
                    self::fail('位点与摘要不匹配');
                } catch (CheckpointException $error) {
                    self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
                }
            }
            self::assertSame($initial->position, $cdc->getCheckpoint()->position);
        });
    }
}
