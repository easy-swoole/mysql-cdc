<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\Binlog\Data\Query;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Protocol\Connection;

/** 对照源端 QUERY、实际留存的行和事务回调。每个场景使用独立的临时库。 */
final class SourceQueryTest extends MySqlTestCase
{
    private function sample(callable $write, callable $verify): void
    {
        $this->runInCoroutine(function () use ($write, $verify): void {
            $db = 'cdc_query_' . bin2hex(random_bytes(6));
            $sql = new Connection($this->config);
            $sql->connect();
            $sql->query("CREATE DATABASE {$db} CHARACTER SET utf8mb4");
            $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-query-'));
            try {
                $sql->query("USE {$db}");
                $sql->query('CREATE TABLE tx_t (id INT PRIMARY KEY) ENGINE=InnoDB');
                $sql->query('CREATE TABLE nt_t (id INT PRIMARY KEY) ENGINE=MyISAM');
                $this->config->setDatabase($db);
                $this->config->setServerId(19045);
                $cdc = new MysqlCdc($this->config);
                $cdc->initialize();
                $write($sql, $db);
                $sql->query('INSERT INTO tx_t VALUES (99)');
                $version = ServerVersion::number($sql->query('SELECT VERSION() AS v')[0]['v']);
                $status = $version >= 80400 ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
                $end = (int) $sql->query($status)[0]['Position'];
                $queries = [];
                foreach ($cdc->events(StartupMode::RESUME) as $event) {
                    if ($event->data instanceof Query) {
                        self::assertSame(0, $event->data->errorCode);
                        $queries[] = $event->data->sql;
                    }
                    if ($event->type->isHeartbeat()) {
                        self::fail("未能在位置 {$end} 读到标记事务");
                    }
                    if ($event->nextPosition === $end) {
                        self::assertSame(EventType::XID, $event->type);
                        break;
                    }
                }
                $transactions = [];
                $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$transactions, $end): void {
                    self::assertTrue($tx->isCommitted());
                    self::assertCount(1, $tx->getEvents());
                    if ($tx->getEndPosition() === $end) {
                        self::assertSame(['id' => 99], $tx->getEvents()[0]->getAfter());
                        $cdc->stop();
                        return;
                    }
                    $transactions[] = $tx;
                })->subscribe(StartupMode::RESUME);
                self::assertSame($end, $cdc->getCheckpoint()->position);
                // 用独立连接核对已提交的行，排除写入连接尚未结束的事务。
                $reader = new Connection($this->config);
                $reader->connect();
                try {
                    $verify($reader, $queries, $transactions, $db);
                } finally {
                    $reader->close();
                }
            } finally {
                $sql->query("DROP DATABASE {$db}");
                $sql->close();
                $this->removeCheckpoint();
            }
        });
    }

    public function testDefaultEncryptionAndFlushTable(): void
    {
        $this->sample(static function (Connection $sql): void {
            $sql->query("ALTER DATABASE DEFAULT ENCRYPTION = 'Y'");
            $sql->query('FLUSH TABLE');
            $sql->query('FLUSH TABLE tx_t, nt_t');
        }, static function (Connection $sql, array $queries, array $transactions, string $db): void {
            self::assertSame(["ALTER DATABASE DEFAULT ENCRYPTION = 'Y'", 'FLUSH TABLE',
                'FLUSH TABLE tx_t, nt_t', 'BEGIN'], $queries);
            self::assertCount(1, $transactions);
            $event = $transactions[0]->getEvents()[0];
            self::assertSame($db, $event->getDatabase());
            self::assertNull($event->getTable());
            self::assertSame([], $event->getSchemaChanges());
        });
    }

    public function testNonTransactionalWritesFollowLoggedCommitGroups(): void
    {
        $this->sample(static function (Connection $sql): void {
            $strict = $sql->query('SELECT @@enforce_gtid_consistency AS mode')[0]['mode'] === 'ON';
            $sql->query('BEGIN');
            $sql->query('INSERT INTO tx_t VALUES (1)');
            try {
                $sql->query('INSERT INTO nt_t VALUES (2)');
                self::assertFalse($strict);
            } catch (MySqlException $e) {
                self::assertTrue($strict);
                self::assertSame(1785, $e->getCode());
            } finally {
                $sql->query('ROLLBACK');
            }
            $id = bin2hex(random_bytes(6));
            $sql->query("XA START '{$id}'");
            $sql->query('INSERT INTO nt_t VALUES (3)');
            $sql->query("XA END '{$id}'");
            $sql->query("XA ROLLBACK '{$id}'");
        }, static function (Connection $sql, array $queries, array $transactions): void {
            self::assertSame([99], array_column($sql->query('SELECT id FROM tx_t'), 'id'));
            $ids = array_column($sql->query('SELECT id FROM nt_t ORDER BY id'), 'id');
            $strict = $sql->query('SELECT @@enforce_gtid_consistency AS mode')[0]['mode'] === 'ON';
            self::assertSame($strict ? [3] : [2, 3], $ids);
            self::assertCount(count($ids), $transactions);
            self::assertSame(count($ids), count(array_keys($queries, 'COMMIT', true)));
            foreach ($transactions as $i => $tx) {
                self::assertFalse($tx->isXa());
                self::assertSame('nt_t', $tx->getEvents()[0]->getTable());
                self::assertSame(['id' => $ids[$i]], $tx->getEvents()[0]->getAfter());
            }
        });
    }

    public function testSavepointCommentsAndPlainControlsHaveSameEffect(): void
    {
        $this->sample(static function (Connection $sql): void {
            foreach ([7, 17, 27, 37] as $id) {
                $xa = $id >= 27;
                $xid = bin2hex(random_bytes(6));
                $comment = in_array($id, [17, 37], true) ? '/*c*/ ' : '';
                $sql->query($xa ? "XA START '{$xid}'" : 'BEGIN');
                $sql->query("INSERT INTO tx_t VALUES ({$id})");
                $sql->query($comment . 'SAVEPOINT s');
                $sql->query('INSERT INTO tx_t VALUES (' . ($id + 1) . ')');
                $sql->query("ROLLBACK {$comment}TO SAVEPOINT s");
                $sql->query("RELEASE {$comment}SAVEPOINT s");
                if ($xa) {
                    $sql->query("XA END '{$xid}'");
                    $sql->query("XA PREPARE '{$xid}'");
                    $sql->query("XA COMMIT '{$xid}'");
                } else {
                    $sql->query('COMMIT');
                }
            }
        }, static function (Connection $sql, array $queries, array $transactions): void {
            self::assertSame([7, 17, 27, 37, 99], array_column($sql->query('SELECT id FROM tx_t ORDER BY id'), 'id'));
            self::assertSame(array_fill(0, 4, 'SAVEPOINT `s`'), array_values(preg_grep('/SAVEPOINT/i', $queries)));
            self::assertCount(4, $transactions);
            foreach ([7, 17, 27, 37] as $i => $id) {
                self::assertSame($id >= 27, $transactions[$i]->isXa());
                self::assertSame(['id' => $id], $transactions[$i]->getEvents()[0]->getAfter());
            }
        });
    }
}
