<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;

final class QueryRoutingTest extends SubscriptionTestCase
{
    private const XA = "X'61',X'',1";

    protected function setUp(): void
    {
        parent::setUp();
        $this->session->run($this->initial, [self::query(300, 'CREATE TABLE t (id INT)')],
            $this->store, static fn(Transaction $tx) => self::assertTrue($tx->isDdl()));
        $this->initial = $this->store->load();
    }

    public function testDdlRollbackStopsBeforeMarkerAndReplaysFromOldSchema(): void
    {
        $events = [self::query(400, 'BEGIN'), self::query(500, 'CREATE TABLE tmp (id INT)'),
            self::query(600, 'ROLLBACK'), self::query(700, 'TRUNCATE TABLE t')];
        for ($pass = 0; $pass < 2; ++$pass) {
            try {
                (new SubscriptionSession())->run($this->store->load(), $events, $this->store,
                    static fn() => self::fail('不能交付回滚的 DDL 或后续标记事务'));
                self::fail('含 DDL 的回滚必须停止');
            } catch (BinlogException $error) {
                self::assertStringContainsString('含 DDL 的事务回滚', $error->getMessage());
            }
            $this->store->close();
            self::assertEquals($this->initial, $this->store->load());
            self::assertSame([300], $this->writes());
        }
    }

    #[TestWith(["CREATE USER 'u'@'localhost'"])]
    #[TestWith(["ALTER USER 'u'@'localhost' ACCOUNT LOCK"])]
    #[TestWith(["RENAME USER 'u' TO 'v'"])]
    #[TestWith(["DROP USER 'u'"])]
    #[TestWith(["CREATE ROLE 'r'"])]
    #[TestWith(["DROP ROLE 'r'"])]
    #[TestWith(["SET DEFAULT ROLE 'r' TO 'u'"])]
    #[TestWith(["GRANT SELECT ON test.t TO 'u'"])]
    #[TestWith(["REVOKE SELECT ON test.t FROM 'u'"])]
    #[TestWith(['ANALYZE TABLE t'])]
    #[TestWith(['ANALYZE TABLE t UPDATE HISTOGRAM ON id'])]
    #[TestWith(['ANALYZE TABLE t DROP HISTOGRAM ON id'])]
    #[TestWith(['/* trace */ optimize /* task */ table test.t'])]
    #[TestWith(['FLUSH TABLES'])]
    #[TestWith(['FLUSH TABLES test.t, other.t;'])]
    #[TestWith(['FLUSH PRIVILEGES, HOSTS, STATUS, USER_RESOURCES'])]
    #[TestWith(["CREATE AGGREGATE FUNCTION f RETURNS INTEGER SONAME 'f.so'"])]
    public function testMaintenanceConfirmsOnStopWithoutChangingSchema(string $sql): void
    {
        $this->consume([self::query(400, $sql)]);
        $this->store->close();
        $checkpoint = $this->store->load();
        self::assertSame(400, $checkpoint->position);
        self::assertSame($this->initial->tables, $checkpoint->tables);
        self::assertSame($this->initial->schemaMetadata, $checkpoint->schemaMetadata);
        self::assertNotSame($this->initial->historyDigest, $checkpoint->historyDigest);
        $seen = [];
        (new SubscriptionSession())->run($checkpoint, [self::query(500, 'BEGIN'), ...self::insert(600, 't', 9),
            self::query(700, 'COMMIT')], $this->store, static function (Transaction $tx) use (&$seen): void {
                self::assertCount(1, $tx->getEvents());
                $seen[] = $tx->getEvents()[0]->getAfter();
            });
        self::assertSame([['id' => 9]], $seen);
        self::assertSame([300, 400, 700], $this->writes());
    }

    public function testSystemDatabaseDoesNotIgnoreGrants(): void
    {
        $this->initial = new Checkpoint('source', 'mysql', 'log.1', 300, $this->initial->tables,
            $this->initial->schemaMetadata, 0, historyDigest: $this->initial->historyDigest);
        $this->store->initialize($this->initial, true);
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('无法判断 QUERY');
        $this->consume([self::query(400, "GRANT SELECT ON test.t TO 'u'")]);
    }

    #[TestWith(['standalone', 'REPAIR TABLE t', '无法判断 QUERY'])]
    #[TestWith(['standalone', 'FLUSH STATUS, UNKNOWN', '无法判断 QUERY'])]
    #[TestWith(['standalone', 'SET @x=1', '无法判断 QUERY'])]
    #[TestWith(['standalone', 'CREATE TEMPORARY TABLE tmp (id INT)', '无法判断 QUERY'])]
    #[TestWith(['standalone', 'DROP TEMPORARY TABLE tmp', '无法判断 QUERY'])]
    #[TestWith(['standalone', 'DROP TABLESPACE ts', '无法判断 QUERY'])]
    #[TestWith(['standalone', 'DROP LOGFILE GROUP lg ENGINE=NDB', '无法判断 QUERY'])]
    #[TestWith(['standalone', "GRANT SELECT ON test.t TO 'u'", '错误码 123', 123])]
    #[TestWith(['xa', 'FLUSH PRIVILEGES', 'XA 分支'])]
    #[TestWith(['ended', 'ANALYZE TABLE t', 'XA 分支'])]
    #[TestWith(['standalone', 'UNKNOWN', '无法判断 QUERY'])]
    #[TestWith(['ordinary', 'UNKNOWN', '无法判断 QUERY'])]
    #[TestWith(['xa', 'UNKNOWN', '无法判断 QUERY'])]
    #[TestWith(['standalone', 'INSERT INTO t VALUES(1)', '数据变更'])]
    #[TestWith(['standalone', 'CREATE VIEW v AS SELECT 1', '错误码 123', 123])]
    #[TestWith(['ordinary', 'COMMIT', '错误码 123', 123])]
    #[TestWith(['standalone', 'SAVEPOINT s', '缺少活动事务'])]
    #[TestWith(['ended', 'RELEASE SAVEPOINT s', '缺少活动事务'])]
    #[TestWith(['ended', 'DROP TABLE other.t', 'XA 分支'])]
    #[TestWith(['ended', 'CREATE VIEW v AS SELECT 1', 'XA 分支'])]
    public function testUnsafeQueryCannotConfirmOrSkipToMarker(
        string $phase, string $sql, string $reason, int $errorCode = 0,
    ): void {
        $events = [];
        if ($phase !== 'standalone') {
            $events[] = self::query(400, $phase === 'ordinary' ? 'BEGIN' : 'XA START ' . self::XA);
            array_push($events, ...self::insert(500, 't', 7));
            if ($phase === 'ended') {
                $events[] = self::query(600, 'XA END ' . self::XA);
            }
        }
        $events[] = self::event(EventType::QUERY, pack('VVCvv', 1, 0, 4, $errorCode, 0) . "test\0" . $sql, 700);
        $events[] = self::query(800, 'TRUNCATE TABLE t');
        try {
            $this->consume($events);
            self::fail('不能确认异常语句');
        } catch (BinlogException $error) {
            self::assertStringContainsString('log.1 QUERY 下一位置 700', $error->getMessage());
            self::assertStringContainsString($reason, $error->getMessage());
        }
        self::assertEquals($this->initial, $this->store->load());
        self::assertSame([], $this->store->pendingXa());
    }

    #[TestWith(['ROLLBACK TO s'])]
    #[TestWith(['ROLLBACK WORK TO SAVEPOINT s'])]
    public function testSavepointDoesNotEndOrdinaryTransaction(string $rollback): void
    {
        $events = [self::query(400, 'BEGIN'), self::query(500, 'SAVEPOINT s'), self::query(600, $rollback),
            ...self::insert(700, 't', 7), self::event(EventType::XID, pack('P', 42), 800)];
        $this->session->run($this->initial, $events, $this->store, function (Transaction $tx): void {
            self::assertSame([300], $this->writes());
            self::assertTrue($tx->isCommitted());
            self::assertSame(42, $tx->getXid());
            self::assertSame(['id' => 7], $tx->getEvents()[0]->getAfter());
        });
        self::assertSame([300, 800], $this->writes());
    }

    public function testSavepointInXaOnlyConfirmsAtPrepareAndCommit(): void
    {
        $this->consume([self::query(400, 'XA START ' . self::XA), self::query(500, 'SAVEPOINT s'),
            self::query(600, 'RELEASE SAVEPOINT s'), ...self::insert(700, 't', 8),
            self::query(800, 'XA END ' . self::XA),
            self::event(EventType::XA_PREPARE, pack('CVVV', 0, 1, 1, 0) . 'a', 900)]);
        self::assertSame([300, 900], $this->writes());
        self::assertCount(1, $this->store->pendingXa());
        (new SubscriptionSession())->run($this->store->load(), [self::query(1000, 'XA COMMIT ' . self::XA)],
            $this->store, static function (Transaction $tx): void {
                self::assertTrue($tx->isCommitted());
                self::assertSame(['id' => 8], $tx->getEvents()[0]->getAfter());
            });
        self::assertSame([], $this->store->pendingXa());
        self::assertSame([300, 900, 1000], $this->writes());
    }

    public function testMaintenanceCannotConfirmAnOpenTransaction(): void
    {
        $events = [self::query(400, 'BEGIN'), ...self::insert(500, 't', 7),
            self::query(600, 'FLUSH STATUS'), self::query(700, 'COMMIT')];
        $this->session->run($this->initial, $events, $this->store, function (Transaction $tx): void {
            self::assertSame([300], $this->writes());
            self::assertSame(700, $tx->getEndPosition());
            self::assertSame(['id' => 7], $tx->getEvents()[0]->getAfter());
        });
        self::assertSame([300, 700], $this->writes());
    }

    public function testFilteredAndUnrelatedQueriesKeepBoundaries(): void
    {
        $events = [self::query(400, 'BEGIN'), self::query(500, 'CREATE TABLE other.t (id INT)'),
            ...self::insert(600, 't', 8, 'other'), self::query(700, 'COMMIT'),
            self::query(900, 'CREATE DEFINER=`u`@`%` PROCEDURE p() BEGIN DROP TABLE t; END'),
            self::query(1100, 'CREATE OR REPLACE ALGORITHM=MERGE SQL SECURITY INVOKER VIEW v AS SELECT * FROM t'),
            self::query(1200, 'BEGIN'), ...self::insert(1300, 't', 9), self::query(1400, 'COMMIT')];
        $seen = [];
        $this->session->run($this->initial, $events, $this->store, static function (Transaction $tx) use (&$seen): void {
            $seen[] = $tx->getEvents()[0]->getAfter();
        });
        self::assertSame([['id' => 9]], $seen);
        self::assertSame([300, 1400], $this->writes());
        self::assertSame($this->initial->tables, $this->store->load()->tables);
    }
}
