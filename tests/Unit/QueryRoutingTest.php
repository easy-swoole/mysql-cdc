<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;

final class QueryRoutingTest extends SubscriptionTestCase
{
    private const XA = "X'61',X'',1";

    protected function setUp(): void
    {
        parent::setUp();
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')],
            $this->store, new SubscriptionOptions(static fn(Transaction $tx) => self::assertTrue($tx->isDdl())));
        $this->initial = $this->store->load();
    }

    public function testDdlRollbackStopsBeforeMarkerAndReplaysFromOldSchema(): void
    {
        $events = [$this->query('BEGIN'), $this->query('CREATE TABLE tmp (id INT)'),
            $this->query('ROLLBACK'), $this->query('TRUNCATE TABLE t')];
        for ($pass = 0; $pass < 2; ++$pass) {
            try {
                (new SubscriptionSession())->subscribe($this->store->load(), $events, $this->store,
                    new SubscriptionOptions(static fn() => self::fail('不能交付回滚的 DDL 或后续标记事务')));
                self::fail('含 DDL 的回滚必须停止');
            } catch (BinlogException $error) {
                self::assertStringContainsString('含 DDL 的事务回滚', $error->getMessage());
            }
            $this->store->close();
            self::assertEquals($this->initial, $this->store->load());
            self::assertSame([$this->initial->position], $this->writes());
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
    #[TestWith(['FLUSH TABLE'])]
    #[TestWith(['FLUSH TABLE test.t'])]
    #[TestWith(['FLUSH TABLE test.t, other.t;'])]
    #[TestWith(['FLUSH TABLES'])]
    #[TestWith(['FLUSH TABLES test.t, other.t;'])]
    #[TestWith(['FLUSH PRIVILEGES, HOSTS, STATUS, USER_RESOURCES'])]
    #[TestWith(["CREATE AGGREGATE FUNCTION f RETURNS INTEGER SONAME 'f.so'"])]
    public function testMaintenanceConfirmsOnStopWithoutChangingSchema(string $sql): void
    {
        $this->consume([$this->query($sql)]);
        $this->store->close();
        $checkpoint = $this->store->load();
        self::assertSame($this->position, $checkpoint->position);
        self::assertSame($this->initial->tables, $checkpoint->tables);
        self::assertSame($this->initial->schemaMetadata, $checkpoint->schemaMetadata);
        $seen = [];
        (new SubscriptionSession())->subscribe($checkpoint, [$this->query('BEGIN'), ...$this->insert('t', 9),
            $this->query('COMMIT')], $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                self::assertCount(1, $tx->getEvents());
                $seen[] = $tx->getEvents()[0]->getAfter();
            }));
        self::assertSame([['id' => 9]], $seen);
        self::assertSame([$this->initial->position, $checkpoint->position, $this->position], $this->writes());
    }

    public function testSystemDatabaseDoesNotIgnoreGrants(): void
    {
        $this->initial = new Checkpoint('source', 'mysql', 'log.1', $this->position, $this->initial->tables,
            $this->initial->schemaMetadata, 0);
        $this->store->initialize($this->initial, true);
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('无法判断 QUERY');
        $this->consume([$this->query("GRANT SELECT ON test.t TO 'u'")]);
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
            $events[] = $this->query($phase === 'ordinary' ? 'BEGIN' : 'XA START ' . self::XA);
            array_push($events, ...$this->insert('t', 7));
            if ($phase === 'ended') {
                $events[] = $this->query('XA END ' . self::XA);
            }
        }
        $events[] = $this->nextEvent(EventType::QUERY, pack('VVCvv', 1, 0, 4, $errorCode, 0) . "test\0" . $sql);
        $events[] = $this->query('TRUNCATE TABLE t');
        try {
            $this->consume($events);
            self::fail('不能确认异常语句');
        } catch (BinlogException $error) {
            self::assertStringContainsString('log.1 QUERY 下一位置 ' . $events[count($events) - 2]->nextPosition, $error->getMessage());
            self::assertStringContainsString($reason, $error->getMessage());
        }
        self::assertEquals($this->initial, $this->store->load());
        self::assertSame([], $this->store->pendingXa());
    }

    #[TestWith(['ROLLBACK TO s'])]
    #[TestWith(['ROLLBACK WORK TO SAVEPOINT s'])]
    public function testSavepointDoesNotEndOrdinaryTransaction(string $rollback): void
    {
        $events = [$this->query('BEGIN'), $this->query('SAVEPOINT s'), $this->query($rollback),
            ...$this->insert('t', 7), $this->nextEvent(EventType::XID, pack('P', 42))];
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(function (Transaction $tx): void {
                self::assertSame([$this->initial->position], $this->writes());
                self::assertTrue($tx->isCommitted());
                self::assertSame(42, $tx->getXid());
                self::assertSame(['id' => 7], $tx->getEvents()[0]->getAfter());
            }));
        self::assertSame([$this->initial->position, $this->position], $this->writes());
    }

    public function testSavepointInXaOnlyConfirmsAtPrepareAndCommit(): void
    {
        $this->consume([$this->query('XA START ' . self::XA), $this->query('SAVEPOINT s'),
            $this->query('RELEASE SAVEPOINT s'), ...$this->insert('t', 8),
            $this->query('XA END ' . self::XA),
            $this->xaPrepare('a')]);
        $prepared = $this->position;
        self::assertSame([$this->initial->position, $prepared], $this->writes());
        self::assertCount(1, $this->store->pendingXa());
        (new SubscriptionSession())->subscribe($this->store->load(), [$this->query('XA COMMIT ' . self::XA)],
            $this->store,
            new SubscriptionOptions(static function (Transaction $tx): void {
                self::assertTrue($tx->isCommitted());
                self::assertSame(['id' => 8], $tx->getEvents()[0]->getAfter());
            }));
        self::assertSame([], $this->store->pendingXa());
        self::assertSame([$this->initial->position, $prepared, $this->position], $this->writes());
    }

    public function testMaintenanceCannotConfirmAnOpenTransaction(): void
    {
        $events = [$this->query('BEGIN'), ...$this->insert('t', 7),
            $this->query('FLUSH STATUS'), $this->query('COMMIT')];
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(function (Transaction $tx): void {
                self::assertSame([$this->initial->position], $this->writes());
                self::assertSame($this->position, $tx->getEndPosition());
                self::assertSame(['id' => 7], $tx->getEvents()[0]->getAfter());
            }));
        self::assertSame([$this->initial->position, $this->position], $this->writes());
    }

    /** S408。外库同名表的列级约束可解析，不能改动订阅表。 */
    public function testForeignColumnChecksOnlyAdvanceCompleteGroups(): void
    {
        $this->consume([
            $this->query('CREATE TABLE other.t (id INT PRIMARY KEY, qty INT CONSTRAINT ck_qty CHECK (qty >= 0))'),
            $this->query('ALTER TABLE other.t ADD price INT CONSTRAINT ck_price CHECK (price > 0) NOT ENFORCED'),
        ]);
        $this->store->close();
        $checkpoint = $this->store->load();
        self::assertSame($this->position, $checkpoint->position);
        self::assertSame($this->initial->tables, $checkpoint->tables);
        self::assertSame($this->initial->schemaMetadata, $checkpoint->schemaMetadata);
        self::assertSame([$this->initial->position, $this->position], $this->writes());
    }

    public function testFilteredAndUnrelatedQueriesKeepBoundaries(): void
    {
        $events = [$this->query('BEGIN'), $this->query('CREATE TABLE other.t (id INT)'),
            ...$this->insert('t', 8, 'other'), $this->query('COMMIT'),
            $this->query('CREATE DEFINER=`u`@`%` PROCEDURE p() BEGIN DROP TABLE t; END'),
            $view = $this->query('CREATE OR REPLACE ALGORITHM=MERGE SQL SECURITY INVOKER VIEW v AS SELECT * FROM t'),
            $this->query('BEGIN'), ...$this->insert('t', 9), $this->query('COMMIT')];
        $seen = [];
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$seen): void {
                $seen[] = $tx->getEvents()[0]->getAfter();
            }));
        self::assertSame([['id' => 9]], $seen);
        self::assertSame([$this->initial->position, $view->nextPosition, $this->position], $this->writes());
        self::assertSame(['v' => true], $this->store->load()->schemaMetadata['views']);
        self::assertSame($this->initial->tables, $this->store->load()->tables);
    }
}
