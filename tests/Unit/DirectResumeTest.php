<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\CheckpointProgress;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use EasySwoole\MysqlCdc\Runtime\BinlogScanner;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Runtime\SourceInspector;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\SubscriptionState;
use EasySwoole\MysqlCdc\Tests\Support\ReplicaTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;

final class DirectResumeTest extends ReplicaTestCase
{
    /** S372。旧地址仍在配置时不能绕过故障，移除后允许通过同 UUID 的新地址恢复。 */
    public function testManagementOnlyUsesOneConfiguredAddress(): void
    {
        $this->withSource([['sameSource' => true]], function (Config $config): void {
            $config->setGtidMode(true);
            $offline = ['host' => '127.0.0.1', 'port' => 1];
            $old = $this->store->load();
            $saved = new Checkpoint($old->serverUuid, $old->database, $old->file, $old->position, $old->tables,
                $old->schemaMetadata, 0, gtidSet: '', sourceAddress: $offline);
            $this->store->initialize($saved, true);
            $this->store->close();
            $config->setStandby([$offline]);
            $cdc = (new MysqlCdc($config))->setOnDisconnect(static fn() => self::fail('管理操作不触发重连'));
            try {
                $cdc->initialize(StartupMode::RESUME);
                self::fail('不能跳过仍在配置中的断点地址');
            } catch (BootstrapException $error) {
                self::assertNotNull($error->getPrevious());
            }
            self::assertEquals($saved, $cdc->getCheckpoint());
            $config->setStandby([]);
            self::assertEquals($saved, $cdc->initialize());
            self::assertEquals($saved, $cdc->getCheckpoint());
        });
    }

    /** S373。查询与复制使用同一 VIP，第二次连接已指向不同节点。 */
    public function testReplicaIdentityChangesBetweenInspectionAndDump(): void
    {
        $this->withSource([null, [self::START, 1234, [], 'changed', 'uuid' => 'other']], function (Config $config): void {
            $cdc = new MysqlCdc($config);
            $before = $cdc->getCheckpoint();
            try {
                $cdc->events()->current();
                self::fail('不允许在另一个节点发起文件复制');
            } catch (\RuntimeException $error) {
                self::assertStringContainsString($config->getHost() . ':' . $config->getPort(), $error->getMessage());
                self::assertStringContainsString('预期 UUID source', $error->getMessage());
                self::assertStringContainsString('实际 UUID other', $error->getMessage());
            }
            self::assertEquals($before, $cdc->getCheckpoint());
        });
    }

    /** S225。在回调外保留对象，验证连接释放不依赖对象析构。 */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testQueryConnectionsCloseAfterUse(bool $fail): void
    {
        $this->withSource([null, null], static function (Config $config) use ($fail): void {
            $connections = [];
            $connecting = 0;
            $transport = new TransportFailure(static function (callable $connect) use (&$connecting): void {
                ++$connecting;
                $connect();
            });
            $error = new \RuntimeException('读取字典失败');
            foreach ([0, 1] as $index) {
                $operation = static function (Connection $db, array $source) use (
                    &$connections, $error, $fail,
                ): Checkpoint {
                    $connections[] = $db;
                    self::assertTrue($db->isConnected());
                    $logs = $db->query('SHOW BINARY LOGS');
                    if ($fail) {
                        throw $error;
                    }
                    self::assertCount(1, $logs);
                    return new Checkpoint($source['uuid'], 'test', $logs[0]['Log_name'], 4, [], [], 0);
                };
                try {
                    SourceInspector::inspect($config, false, $operation, $transport);
                    self::assertFalse($fail);
                } catch (\RuntimeException $caught) {
                    self::assertTrue($fail);
                    self::assertSame($error, $caught);
                }
                self::assertFalse($connections[$index]->isConnected());
            }
            self::assertNotSame($connections[0], $connections[1]);
            self::assertSame(2, $connecting);
        });
    }

    public function testResumeAndRetrySendOnlyTheLastDurablePosition(): void
    {
        $first = [$this->query('BEGIN'), ...$this->insert('t', 1), $this->query('COMMIT')];
        $end = $this->position;
        $second = [$this->query('BEGIN'), ...$this->insert('t', 2), $this->query('COMMIT')];
        // null 表示元数据连接。独立恢复不拉流，有限扫描使用 serverId 0。
        $read = [self::START, 1234, $first];
        $script = [null, [self::START, 0, $first], null, $read, null, $read, null, $read, null, [$end, 1234, $second]];
        $this->withSource($script, function (Config $config) use ($end): void {
            $cdc = new MysqlCdc($config);
            $start = $cdc->initialize(StartupMode::RESUME);
            $scanner = new BinlogScanner($config, 'source');
            self::assertSame([], iterator_to_array($scanner->range($start, self::FILE, self::START, DecodeMode::SCHEMA)));
            SchemaVerifier::verifySchema($start, [], self::FILE, self::START,
                $scanner->range($start, self::FILE, $end, DecodeMode::SCHEMA));
            self::assertSame(EventType::ROTATE, $cdc->events()->current()->type);
            self::assertSame(['id' => 1], $cdc->rows(StartupMode::RESUME)->current()->after);
            self::assertEquals($start, $cdc->getCheckpoint());
            $ids = [];
            $retries = 0;
            $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$ids): void {
                $ids[] = $tx->getEvents()[0]->getAfter()['id'];
                if (count($ids) === 2) {
                    $cdc->stop();
                }
            })
            ->setOnDisconnect(static function (DisconnectEvent $event) use ($cdc, $end, &$retries): bool {
                self::assertSame(DisconnectPhase::SUBSCRIBE, $event->getPhase());
                self::assertSame($end, $cdc->getCheckpoint()->position);
                return ++$retries === 1;
            })->subscribe();
            self::assertSame(1, $retries);
            self::assertSame([1, 2], $ids);
            self::assertSame($this->position, $cdc->getCheckpoint()->position);
        });
    }

    #[TestWith(['rotate'])]
    #[TestWith(['gap'])]
    #[TestWith(['crc'])]
    public function testBadStreamCannotBeAcknowledgedOrRetried(string $fault): void
    {
        $end = self::START + 100 + (int) ($fault === 'gap');
        $event = self::event(EventType::IGNORABLE, str_repeat("\0", 81), $end);
        $this->position = $end;
        $this->withSource([null, [self::START, 1234, [$event], $fault]], function (Config $config) use ($fault): void {
            $cdc = new MysqlCdc($config);
            try {
                $cdc->setOnTransaction(static fn() => self::fail('断档或损坏不能交付'))
                    ->setOnDisconnect(static fn() => self::fail('协议或连续性错误不能重连'))
                    ->subscribe(StartupMode::RESUME);
                self::fail('损坏的复制流必须停止');
            } catch (CheckpointException $error) {
                self::assertNotSame('crc', $fault);
                self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
            } catch (BinlogException $error) {
                self::assertSame('crc', $fault);
                self::assertStringContainsString('CRC32', $error->getMessage());
                self::assertStringContainsString((string) $this->position, $error->getMessage());
            }
            self::assertSame(self::START, $cdc->getCheckpoint()->position);
        });
    }

    #[TestWith(['purge'])]
    #[TestWith(['oversize'])]
    public function testOnlyConfirmedMissingLogsAreReportedAsPurged(string $fault): void
    {
        $this->withSource([null, [self::START, 1234, [], $fault]], function (Config $config) use ($fault): void {
            $cdc = new MysqlCdc($config);
            try {
                $cdc->setOnTransaction(static fn() => self::fail())
                    ->setOnDisconnect(static fn() => self::fail('1236 不能触发重连'))
                    ->subscribe();
                self::fail('源端拒绝复制命令');
            } catch (\RuntimeException $error) {
                if ($fault === 'purge') {
                    self::assertInstanceOf(CheckpointException::class, $error);
                    self::assertSame(CheckpointError::BINLOG_PURGED, $error->reason);
                } else {
                    self::assertSame(1236, $error->getCode());
                }
            }
            self::assertSame(self::START, $cdc->getCheckpoint()->position);
        });
    }

    /** S96、S97。只有定位探测文件头，演进流从 C 开始，复核后仅发布目标之前的结构。 */
    #[TestWith([false])]
    #[TestWith([true])]
    public function testSeekReadsOnlyTheRequiredRanges(bool $missing): void
    {
        $this->position = 126;
        $set = $this->nextEvent(EventType::PREVIOUS_GTIDS, pack('P', 0));
        $start = $this->position;
        $this->store->advance(new BinlogPosition(self::FILE, self::START, 'source'),
            new CheckpointProgress(new BinlogPosition(self::FILE, $start, 'source'), null));
        $this->store->close();
        $ddl = $this->query('ALTER TABLE t RENAME COLUMN id TO amount');
        $body = "\0" . str_repeat("\xaa", 16) . pack('PCPP', 105, 2, 0, 1) . str_repeat("\0", 7);
        $query = pack('VVCvv', 1, 0, 4, 0, 0) . "test\0DROP TABLE t";
        $length = 2 * Event::HEADER_LENGTH + strlen($body) + 1 + strlen($query);
        $group = [$this->nextEvent(EventType::GTID, $body . chr($length)), $this->nextEvent(EventType::QUERY, $query)];
        $script = [null, [4, 0, [$set, $ddl, ...$group]]];
        if (!$missing) {
            $script[] = [$start, 0, [$ddl, ...$group]];
        }
        $this->withSource($script, function (Config $config) use ($missing, $ddl): void {
            $cdc = new MysqlCdc($config);
            $old = $cdc->getCheckpoint();
            try {
                $next = $cdc->seekToGtid('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:' . ($missing ? 106 : 105));
                self::assertFalse($missing);
                self::assertSame($ddl->nextPosition, $next->position);
                self::assertSame('amount', $next->tables['t'][0]['COLUMN_NAME']);
                self::assertEquals($next, $cdc->getCheckpoint());
            } catch (CheckpointException $error) {
                self::assertTrue($missing, $error->getMessage());
                self::assertSame(CheckpointError::INVALID_POSITION, $error->reason);
                self::assertEquals($old, $cdc->getCheckpoint());
            }
        });
    }

    /** S159。准备段已经落盘，普通事务只完成了回调。 */
    #[TestWith(['retry'])]
    #[TestWith(['restart'])]
    #[TestWith(['damaged'])]
    public function testPendingXaAndUnflushedBatch(string $mode): void
    {
        $gtid = fn(int $n) => $this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', $n));
        $sid = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:';
        $xid = "X'61',X'',1";
        $saved = [$gtid(100), $this->query("XA START {$xid}"), ...$this->insert('t', 100),
            $this->query("XA END {$xid}"), $this->nextEvent(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . 'a'),
            $gtid(101), $this->query('BEGIN'), ...$this->insert('t', 101), $this->query('COMMIT')];
        $this->session->subscribe($this->store->load(), $saved, $this->store, null);
        $this->store->close();
        $checkpoint = $this->store->load();
        self::assertSame($sid . '101', $checkpoint->lastGtid);
        $batch = [$gtid(102), $this->query('BEGIN'), ...$this->insert('t', 102), $this->query('COMMIT')];
        $finish = [...$batch, $gtid(103), $this->query("XA COMMIT {$xid}")];
        $script = [null, [$checkpoint->position, 1234, $batch], null, [$checkpoint->position, 1234, $finish]];
        $this->withSource($script, function (Config $config) use ($mode, $sid, $checkpoint): void {
            $config->setCheckpointBatchSize(3);
            $config->setCheckpointInterval(60000);
            $db = new PDO('sqlite:' . $this->store->path);
            $cdc = new MysqlCdc($config);
            $ids = [];
            $accept = static function (Transaction $tx) use (&$ids, &$cdc, $sid, $mode): void {
                $ids[] = $tx->getEvents()[0]->getAfter()['id'];
                if ($tx->isXa()) {
                    $state = $cdc->getState();
                    $delivered = $mode === 'retry' ? 2 : 1;
                    self::assertSame($delivered, $state->getProcessedTransactions());
                    self::assertSame($delivered, $state->getDeliveredTransactions());
                    self::assertSame($delivered, $state->getDeliveredRows());
                    self::assertSame(5 * $delivered + 2, $state->getReceivedEvents());
                    self::assertSame($sid . '100', $tx->getPrepareGtid());
                    self::assertSame($sid . '103', $tx->getGtid());
                    $cdc->stop();
                }
            };
            $retry = static function () use ($cdc, $mode, $db, $checkpoint): bool {
                $state = $cdc->getState();
                self::assertSame(1, $state->getProcessedTransactions());
                self::assertSame(1, $state->getDeliveredTransactions());
                self::assertSame(1, $state->getDeliveredRows());
                self::assertSame(5, $state->getReceivedEvents());
                self::assertSame($checkpoint->position, $state->getProcessedPosition()->position);
                self::assertNull($state->getCheckpointDuration());
                self::assertIsInt($state->getCallbackDuration());
                self::assertEquals($checkpoint, $cdc->getCheckpoint());
                self::assertCount(1, $cdc->getPendingXaTransactions());
                if ($mode === 'damaged') {
                    $db->exec("UPDATE cdc_xa_chunk SET payload=X'ff'");
                }
                return $mode !== 'restart';
            };
            try {
                $cdc->setOnTransaction($accept)->setOnDisconnect($retry)->subscribe();
            } catch (ReplicationEndedException) {
                self::assertSame('restart', $mode);
                $cdc = new MysqlCdc($config);
                $cdc->setOnTransaction($accept)->subscribe(StartupMode::RESUME);
            } catch (CheckpointException $error) {
                self::assertSame('damaged', $mode);
                self::assertSame(CheckpointError::INVALID_XA, $error->reason);
                self::assertSame([102, 102], $ids);
                self::assertEquals($checkpoint, $cdc->getCheckpoint());
                self::assertCount(1, $cdc->getPendingXaTransactions());
                self::assertSame(1, $db->query('SELECT COUNT(*) FROM cdc_xa_chunk')->fetchColumn());
                return;
            }
            self::assertEquals(new SubscriptionState(), $cdc->getState());
            self::assertNotSame('damaged', $mode);
            self::assertSame([102, 102, 100], $ids);
            self::assertSame($this->position, $cdc->getCheckpoint()->position);
            self::assertSame([], $cdc->getPendingXaTransactions());
            self::assertSame(0, $db->query('SELECT COUNT(*) FROM cdc_xa_chunk')->fetchColumn());
        });
    }
}
