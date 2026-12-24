<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Docker;

use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Runtime\BinlogScanner;
use EasySwoole\MysqlCdc\Runtime\SchemaSnapshotReader;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use Swoole\Coroutine;
use Swoole\Timer;

/** V06。仅供独立三节点测试集群，会让指定的从节点离组再加入。 */
final class GroupReplicationTest extends MySqlTestCase
{
    public function testMemberJoinDuringSchemaRead(): void
    {
        $port = (int) getenv('CDC_MGR_MEMBER_PORT');
        if (!$port) {
            self::markTestSkipped('需要 CDC_MGR_MEMBER_PORT 指定隔离测试集群的从节点');
        }
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(50321);
        $this->config->setGtidMode(true);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-mgr-'));
        try {
            $this->runInCoroutine(function () use ($port): void {
                $config = clone $this->config;
                $config->setPort($port);
                $config->setTimeout(30);
                $member = new Connection($config);
                $member->connect();
                $sql = new Connection($this->config);
                $sql->connect();
                $version = ServerVersion::number($sql->query('SELECT VERSION() AS v')[0]['v']);
                $online = "SELECT COUNT(*) AS n FROM performance_schema.replication_group_members WHERE MEMBER_STATE='ONLINE'";
                self::assertSame(3, (int) $sql->query($online)[0]['n']);
                self::assertSame('SECONDARY', $member->query('SELECT MEMBER_ROLE AS r FROM performance_schema.replication_group_members
                    WHERE MEMBER_ID = @@server_uuid')[0]['r']);
                $prefix = 'probe_' . bin2hex(random_bytes(4)) . '_';
                $tables = [];
                $offline = false;
                try {
                    for ($i = 0; $i < 100; ++$i) {
                        $sql->query("CREATE TABLE {$prefix}{$i}(id INT PRIMARY KEY) ENGINE=InnoDB");
                        $tables[] = $prefix . $i;
                    }
                    $cdc = new MysqlCdc($this->config);
                    $status = $version >= 80400 ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
                    foreach (['ordinary', 'join', 'ddl'] as $case) {
                        if ($case === 'join') {
                            $member->query('STOP GROUP_REPLICATION');
                            $offline = true;
                        }
                        $start = $cdc->reset();
                        $first = $case === 'join' ? 101 : 1;
                        $inject = true;
                        // 在真实字典查询之间注入事件，扫描端使用与 Bootstrap 相同的有界复制流。
                        $reader = new SchemaSnapshotReader(static function (string $query) use (
                            &$inject, $sql, $member, $prefix, $case, $first, $online, &$offline,
                        ): array {
                            $result = $sql->query($query);
                            if ($inject) {
                                $inject = false;
                                if ($case === 'ddl') {
                                    $sql->query("ALTER TABLE {$prefix}0 ADD n INT");
                                } else {
                                    $sql->query("INSERT INTO {$prefix}0 VALUES ({$first})");
                                    if ($case === 'join') {
                                        $member->query('START GROUP_REPLICATION');
                                        $offline = false;
                                        for ($i = 0; $i < 200 && (int) $sql->query($online)[0]['n'] !== 3; ++$i) {
                                            Coroutine::sleep(0.05);
                                        }
                                        self::assertSame(3, (int) $sql->query($online)[0]['n']);
                                    }
                                    $sql->query("INSERT INTO {$prefix}0 VALUES (" . ($first + 1) . ')');
                                }
                            }
                            return $result;
                        });
                        $reader->read($version);
                        $end = $sql->query($status)[0];
                        self::assertSame($start->file, $end['File']);
                        $stream = (new BinlogScanner($this->config, $start->serverUuid))
                            ->range($start, $start->file, (int) $end['Position'], DecodeMode::SCHEMA);
                        $events = iterator_to_array($stream, false);
                        $types = array_column($events, 'type');
                        $views = count(array_keys($types, EventType::VIEW_CHANGE, true));
                        try {
                            SchemaVerifier::verifySchema($start, [], $start->file, $start->position, $events);
                        } catch (BootstrapException $error) {
                            if ($case !== 'ddl') {
                                throw $error;
                            }
                            self::assertEquals($start, $cdc->getCheckpoint());
                            continue;
                        }
                        self::assertNotSame('ddl', $case, '窗口中的 ALTER 必须中止采集');
                        self::assertSame($case === 'join' && $version < 80300 ? 1 : 0, $views);
                        $rows = [];
                        $timer = Timer::after(5000, $cdc->stop(...));
                        try {
                            $cdc->setOnTransaction(static function (Transaction $tx) use (&$rows, $cdc): void {
                                $rows[] = $tx->getEvents()[0]->getAfter()['id'];
                                if (count($rows) === 2) {
                                    $cdc->stop();
                                }
                            })->subscribe();
                        } finally {
                            if (Timer::exists($timer)) {
                                Timer::clear($timer);
                            }
                        }
                        self::assertSame([$first, $first + 1], $rows);
                        $saved = $cdc->getCheckpoint();
                        self::assertSame((int) $end['Position'], $saved->position);
                        self::assertSame((string) GtidSet::parse($end['Executed_Gtid_Set']), $saved->gtidSet);
                    }
                } finally {
                    if ($offline) {
                        $member->query('START GROUP_REPLICATION');
                    }
                    if ($tables) {
                        $sql->query('DROP TABLE ' . implode(',', $tables));
                    }
                    $member->close();
                    $sql->close();
                }
            });
        } finally {
            $this->removeCheckpoint();
        }
    }
}
