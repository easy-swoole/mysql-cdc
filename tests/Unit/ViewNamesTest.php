<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\TableFilter;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use RuntimeException;

final class ViewNamesTest extends SubscriptionTestCase
{
    /** S421。断点中的数字名称不能被当作损坏的列表拒绝。 */
    #[TestWith([null])]
    #[TestWith(['report'])]
    #[TestWith([['report']])]
    #[TestWith([['report' => false]])]
    public function testNumericViewAndMalformedMetadata(mixed $invalid): void
    {
        $this->consume([$this->query('CREATE VIEW `0` AS SELECT 1')]);
        $checkpoint = $this->store->load();
        self::assertSame([true], $checkpoint->schemaMetadata['views']);
        $repository = SchemaRepository::fromCheckpoint($checkpoint);
        $repository->apply('test', 'CREATE TABLE IF NOT EXISTS `0`(dummy INT)');
        self::assertFalse($repository->hasTable('test', '0'));

        $db = new PDO('sqlite:' . $this->store->path);
        $header = json_decode($db->query('SELECT schema_json FROM cdc_checkpoint')->fetchColumn(), true);
        $header['metadata']['views'] = $invalid;
        $db->prepare('UPDATE cdc_checkpoint SET schema_json = ?')->execute([json_encode($header)]);
        try {
            $this->store->load();
            self::fail('损坏的视图记录不能用于恢复');
        } catch (CheckpointException $e) {
            self::assertSame(CheckpointError::INVALID_SCHEMA, $e->reason);
            self::assertSame($checkpoint->position, $this->store->loadPosition()->position);
        }
    }

    /** S411。两个同类型同列数的表映射，只有条件建表时的名称归属不同。 */
    #[TestWith([true])]
    #[TestWith([false])]
    public function testConditionalCreateAfterRestart(bool $withView): void
    {
        if ($withView) {
            $this->consume([$this->query('CREATE VIEW report AS SELECT 1 AS n')]);
            $this->store->close();
        }
        $ddl = $after = [];
        $input = [$this->query('CREATE TABLE IF NOT EXISTS report(dummy INT)')];
        if ($withView) {
            $input[] = $this->query('DROP VIEW report');
            $input[] = $this->query('CREATE TABLE IF NOT EXISTS report(id INT)');
        }
        $this->session->subscribe($this->store->load(),
            [...$input, $this->query('BEGIN'), ...$this->insert('report', 7), $this->query('COMMIT')], $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$ddl, &$after): void {
                $event = $tx->getEvents()[0];
                if ($tx->isDdl()) {
                    $ddl[] = $event->getSchema()->getColumnNames();
                } else {
                    $after[] = $event->getAfter();
                }
            }));
        $column = $withView ? 'id' : 'dummy';
        self::assertSame([[$column]], $ddl);
        self::assertSame([[$column => 7]], $after);
        self::assertArrayNotHasKey('views', $this->store->load()->schemaMetadata);
    }

    /** S412。只改变名称的语句才写结构头，其他 DDL 不会丢失视图名。 */
    public function testViewNamesSurviveBaseTableChanges(): void
    {
        $repository = new SchemaRepository(true);
        $repository->apply('Test', 'CREATE DATABASE Test');
        $repository->apply('Test', "CREATE OR REPLACE ALGORITHM=MERGE DEFINER='u'@'%' SQL SECURITY INVOKER
            VIEW `Report` (`Name`) AS SELECT 'DROP TABLE t'");
        $repository->apply('Test', 'ALTER VIEW report AS SELECT 2');
        $repository->apply('Test', 'CREATE VIEW v AS SELECT 3');
        $repository->apply('Test', 'DROP TABLE IF EXISTS REPORT');
        $repository->apply('Test', 'CREATE TABLE IF NOT EXISTS report(dummy INT)');
        $snapshot = $repository->snapshot('test');
        self::assertSame([], $snapshot['tables']);
        self::assertSame(['report' => true, 'v' => true], $snapshot['metadata']['views']);
        $repository = new SchemaRepository(true);
        $repository->load('TEST', $snapshot['tables'], $snapshot['metadata']);
        $repository->apply('test', 'DROP VIEW IF EXISTS TEST.Report, V, unknown');
        self::assertSame([], $repository->views('test'));
        $repository->apply('test', 'CREATE VIEW report AS SELECT 1');
        $repository->apply('test', 'DROP DATABASE test');
        $repository->apply('test', 'CREATE DATABASE test');
        $repository->apply('test', 'CREATE TABLE IF NOT EXISTS report(id BIGINT)');
        self::assertSame(['id'], $repository->getTable('test', 'REPORT')->getColumnNames());

        $this->consume([$view = $this->query('CREATE VIEW v AS SELECT 1'),
            $this->query('CREATE OR REPLACE VIEW v AS SELECT 2'), $this->query('ALTER VIEW v AS SELECT 3'),
            $this->query('CREATE VIEW other.v AS SELECT 2'), $this->query('DROP VIEW other.v')]);
        self::assertSame([$view->nextPosition, $this->position], $this->writes());
        $this->session->subscribe($this->store->load(), [$this->query('CREATE TABLE t (id INT)')], $this->store);
        self::assertSame(['v' => true], $this->store->load()->schemaMetadata['views']);
    }

    /** S413、S414。混合改名的中间名称只在本条语句内生效。 */
    public function testOrderedRenameIsAtomicEvenWhenFiltered(): void
    {
        $session = new SubscriptionSession(filter: new TableFilter(['orders']));
        $session->subscribe($this->initial, [$this->query('CREATE TABLE orders(id INT PRIMARY KEY)'),
            $this->query('CREATE VIEW v AS SELECT 1'), $this->query('RENAME TABLE v TO report')], $this->store);
        $before = $this->store->load();
        self::assertSame(['report' => true], $before->schemaMetadata['views']);
        $sql = 'RENAME TABLE orders TO tmp, report TO orders, tmp TO archive';
        $input = [$this->query($sql)];
        $fail = true;
        $count = 0;
        $callback = new SubscriptionOptions(static function (Transaction $tx) use ($sql, &$fail, &$count): void {
            ++$count;
            self::assertSame(1, $tx->getEventCount());
            $event = $tx->getEvents()[0];
            self::assertNull($event->getTable());
            self::assertSame($sql, $event->toSql()->sql);
            self::assertSame(['orders', 'tmp'], array_column($event->getSchemaChanges(), 'beforeTable'));
            self::assertSame(['tmp', 'archive'], array_column($event->getSchemaChanges(), 'afterTable'));
            self::assertSame(['orders', 'tmp'], array_column($event->getDdlOperations(), 'table'));
            self::assertSame(['tmp', 'archive'], array_column($event->getDdlOperations(), 'newTable'));
            if ($fail) {
                throw new RuntimeException('模拟下游拒绝');
            }
        });
        try {
            $session->subscribe($before, $input, $this->store, $callback);
            self::fail('回调失败应中断');
        } catch (RuntimeException $error) {
            self::assertSame('模拟下游拒绝', $error->getMessage());
        }
        $this->store->close();
        self::assertEquals($before, $this->store->load());
        $fail = false;
        (new SubscriptionSession())->subscribe($before, $input, $this->store, $callback);
        self::assertSame(2, $count);
        $this->store->close();
        $saved = $this->store->load();
        self::assertSame(['orders' => true], $saved->schemaMetadata['views']);
        self::assertSame(['archive'], array_keys($saved->tables));
        self::assertSame(['id'], SchemaRepository::fromCheckpoint($saved)->getTable('test', 'archive')->getPrimaryKey());
    }

    public function testPureViewCommitFailurePreservesGtidAndNames(): void
    {
        $uuid = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';
        $this->initial = new Checkpoint('source', 'test', self::FILE, $this->position, [],
            $this->initial->schemaMetadata, 0, gtidSet: $uuid . ':1', sourceAddress: ['host' => 'a', 'port' => 3306]);
        $this->store->initialize($this->initial, true);
        $input = [$this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', 2)),
            $this->query('CREATE VIEW v AS SELECT 1')];
        $db = new PDO('sqlite:' . $this->store->path);
        $db->exec("CREATE TRIGGER reject_header BEFORE UPDATE OF schema_json ON cdc_checkpoint
            BEGIN SELECT RAISE(ABORT, '拒绝写结构头'); END");
        try {
            $this->consume($input);
            self::fail('纯视图变更必须写入结构头');
        } catch (CheckpointException $error) {
            self::assertStringContainsString('拒绝写结构头', $error->getMessage());
        }
        $this->store->close();
        self::assertEquals($this->initial, $this->store->load());
        $db->exec('DROP TRIGGER reject_header');
        $this->consume($input);
        $saved = $this->store->load();
        self::assertSame($uuid . ':1-2', $saved->gtidSet);
        self::assertSame(['v' => true], $saved->schemaMetadata['views']);
        self::assertSame($this->position, $saved->position);
    }

    #[TestWith(['RENAME TABLE v TO tmp, missing TO v'])]
    #[TestWith(['RENAME TABLE v TO other.v'])]
    public function testUnsafeRenameDoesNotPublish(string $sql): void
    {
        $this->consume([$this->query('CREATE VIEW v AS SELECT 1')]);
        $before = $this->store->load();
        try {
            $this->session->subscribe($before, [$this->query($sql)], $this->store);
            self::fail('改名应停止');
        } catch (BinlogException) {
            self::assertEquals($before, $this->store->load());
        }
    }

    #[TestWith(['CREATE VIEW v AS SELECT 1', false])]
    #[TestWith(['DROP VIEW IF EXISTS other.v, test.v', false])]
    #[TestWith(['CREATE VIEW v AS SELECT 1', true])]
    public function testViewChangesInvalidateCaptureOrHistory(string $sql, bool $duringCapture): void
    {
        $ddl = $this->query($sql);
        $this->expectException(BootstrapException::class);
        $this->expectExceptionMessage($duringCapture ? '采集期间' : '目标 GTID');
        SchemaVerifier::verifySchema($this->initial, [], self::FILE,
            $duringCapture ? $this->initial->position : $ddl->nextPosition, [$ddl]);
    }
}
