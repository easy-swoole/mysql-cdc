<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\ReconnectAction;
use EasySwoole\MysqlCdc\Runtime\SchemaSnapshotReader;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\TestWith;

#[Group('ddl')]
final class BootstrapTest extends MySqlTestCase
{
    public function testRestoredIndexesFollowTheOriginalDeclarations(): void
    {
        $this->withDatabase($this->verifySnapshot(...));
    }

    public function testDescendingKeyAndImplicitIndexSurviveRefreshAndResume(): void
    {
        $this->withDatabase(function (Connection $sql, string $db): void {
            $sql->query('CREATE TABLE p (id INT PRIMARY KEY)');
            $sql->query('CREATE TABLE child (a INT,b INT,KEY rev(a DESC),CONSTRAINT fk FOREIGN KEY ix(a) REFERENCES p(id))');
            $this->config->setDetectImplicitIndexes(true);
            $cdc = new MysqlCdc($this->config);
            foreach ([$cdc->initialize(), $cdc->syncSchema()] as $checkpoint) {
                $table = SchemaRepository::fromCheckpoint($checkpoint)->getTable($db, 'child');
                self::assertSame(['fk'], $table->implicitIndexes);
                self::assertTrue($table->indexes()['rev']->parts[0]->descending);
            }
            $sql->query('ALTER TABLE child ADD c INT');
            $cdc = new MysqlCdc($this->config);
            $this->consumeTransactions($cdc, 1);
            $table = SchemaRepository::fromCheckpoint($cdc->getCheckpoint())->getTable($db, 'child');
            self::assertSame(['fk'], $table->implicitIndexes);
            $sql->query('ALTER TABLE child ADD KEY ab(a,b DESC)');
            $this->consumeTransactions($cdc, 1);
            $table = SchemaRepository::fromCheckpoint($cdc->getCheckpoint())->getTable($db, 'child');
            self::assertSame([], $table->implicitIndexes);
            self::assertTrue($table->indexes()['ab']->parts[1]->descending);
            self::assertEqualsCanonicalizing(['ab', 'rev'], array_keys($table->indexes()));
        });
    }

    public function testHiddenGeneratedPrimaryKeysAcrossSnapshotWorkersAndResume(): void
    {
        $this->withDatabase(function (Connection $sql, string $db): void {
            if (ServerVersion::number($sql->query('SELECT VERSION() AS v')[0]['v']) < 80030) {
                self::markTestSkipped('生成的不可见主键要求 MySQL 8.0.30 及以上');
            }
            $variable = 'show_gipk_in_create_table_and_information_schema';
            $original = (int) $sql->query("SELECT @@GLOBAL.{$variable} AS setting")[0]['setting'];
            $sql->query('SET SESSION sql_generate_invisible_primary_key = ON');
            for ($i = 0; $i < 32; ++$i) {
                $sql->query("CREATE TABLE g{$i} (x INT, y INT, KEY ix(x)) ENGINE=InnoDB");
            }
            $sql->query("SET GLOBAL {$variable} = OFF");
            try {
                $sql->query("SET SESSION {$variable} = OFF");
                self::assertStringNotContainsString('my_row_id', $sql->query('SHOW CREATE TABLE g0')[0]['Create Table']);
                $this->config->setDetectImplicitIndexes(true);
                $cdc = new MysqlCdc($this->config);
                $initial = $cdc->initialize();
                $reset = $cdc->reset();
                $sql->query('INSERT INTO g0 (x,y) VALUES (11,12)');
                $fresh = $cdc->syncSchema();
                self::assertSame([$reset->file, $reset->position], [$fresh->file, $fresh->position]);
                $cdc = new MysqlCdc($this->config);
                foreach ([$initial, $reset, $fresh, $cdc->initialize(StartupMode::RESUME)] as $checkpoint) {
                    $schema = SchemaRepository::fromCheckpoint($checkpoint);
                    for ($i = 0; $i < 32; ++$i) {
                        $table = $schema->getTable($db, "g{$i}");
                        self::assertSame(['my_row_id', 'x', 'y'], $table->getColumnNames());
                        self::assertSame(['my_row_id'], $table->getPrimaryKey());
                        self::assertTrue($table->columns()[0]->attributes->autoIncrement);
                        self::assertTrue($table->columns()[0]->attributes->invisible);
                    }
                }
                $sql->query('UPDATE g0 SET y=13 WHERE x=11');
                $events = [];
                $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$events): void {
                    $events[] = $tx->getEvents()[0];
                    if (count($events) === 2) {
                        $cdc->stop();
                    }
                })->subscribe(StartupMode::RESUME);
                self::assertSame(['my_row_id' => 1, 'x' => 11, 'y' => 12], $events[0]->getAfter());
                self::assertSame(['my_row_id' => 1, 'x' => 11, 'y' => 13], $events[1]->getAfter());
                self::assertStringEndsWith('WHERE `my_row_id` = ?', $events[1]->toSql()->sql);
                self::assertSame(0, (int) $sql->query("SELECT @@GLOBAL.{$variable} AS setting")[0]['setting']);
            } finally {
                $sql->query("SET GLOBAL {$variable} = {$original}");
            }
        });
    }

    private function withDatabase(callable $test): void
    {
        $this->runInCoroutine(function () use ($test): void {
            $sql = new Connection($this->config);
            $db = 'cdc_bootstrap_' . bin2hex(random_bytes(6));
            $sql->connect();
            try {
                $sql->query("CREATE DATABASE `{$db}`");
                try {
                    $sql->query("USE `{$db}`");
                    $this->config->setDatabase($db);
                    $this->config->setServerId(19003);
                    $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-bootstrap-'));
                    try {
                        $test($sql, $db);
                    } finally {
                        $this->removeCheckpoint();
                    }
                } finally {
                    $sql->query("DROP DATABASE `{$db}`");
                }
            } finally {
                $sql->close();
            }
        });
    }

    private function consumeTransactions(MysqlCdc $cdc, int $remaining): void
    {
        $cdc->setOnTransaction(static function () use ($cdc, &$remaining): void {
            if (--$remaining === 0) {
                $cdc->stop();
            }
        })->subscribe(StartupMode::RESUME);
        self::assertSame(0, $remaining);
    }

    #[TestWith(['RENAME INDEX k TO k', 'k'])]
    #[TestWith(['RENAME KEY k TO K', 'K'])]
    #[TestWith(['RENAME INDEX k TO k2', 'k2'])]
    #[TestWith(['RENAME INDEX k TO k2, ADD KEY ab(a,b)', 'k2'])]
    #[TestWith(['ADD KEY ab(a,b), RENAME INDEX k TO k2', 'k2'])]
    public function testRenamedImplicitIndexAfterRestart(string $alter, string $name): void
    {
        $this->withDatabase(function (Connection $sql, string $db) use ($alter, $name): void {
            $sql->query('CREATE TABLE p (id INT PRIMARY KEY)');
            $sql->query('CREATE TABLE child (a INT, b INT, CONSTRAINT k FOREIGN KEY(a) REFERENCES p(id))');
            $this->config->setDetectImplicitIndexes(true);
            $cdc = new MysqlCdc($this->config);
            $initial = SchemaRepository::fromCheckpoint($cdc->initialize());
            self::assertSame(['k'], $initial->getTable($db, 'child')->implicitIndexes);
            $sql->query("ALTER TABLE child {$alter}");
            $this->consumeTransactions($cdc, 1);

            $reader = new MysqlCdc($this->config);
            $restored = SchemaRepository::fromCheckpoint($reader->initialize(StartupMode::RESUME));
            self::assertSame([], $restored->getTable($db, 'child')->implicitIndexes);
            if (!str_contains($alter, 'ADD KEY')) {
                $sql->query('ALTER TABLE child ADD KEY ab(a,b)');
                $this->consumeTransactions($reader, 1);
            }
            $keys = array_unique(array_column($sql->query('SHOW INDEX FROM child'), 'Key_name'));
            self::assertEqualsCanonicalizing([$name, 'ab'], $keys);
            $schema = SchemaRepository::fromCheckpoint($reader->getCheckpoint());
            self::assertEqualsCanonicalizing($keys, array_keys($schema->getTable($db, 'child')->indexes()));
            $sql->query("ALTER TABLE child DROP KEY {$name}");
            $this->consumeTransactions($reader, 1);
            $schema = SchemaRepository::fromCheckpoint($reader->getCheckpoint());
            self::assertSame(['ab'], array_keys($schema->getTable($db, 'child')->indexes()));
        });
    }

    #[TestWith(['ALTER TABLE child DROP KEY k, ADD KEY k(a)', 'child'])]
    #[TestWith(['RENAME TABLE child TO renamed', 'renamed'])]
    #[TestWith(['DROP TABLE child', 'other'])]
    public function testRefreshDoesNotGuessIndexOrigin(string $maintenance, string $candidate): void
    {
        $this->withDatabase(function (Connection $sql, string $db) use ($maintenance, $candidate): void {
            $sql->query('CREATE TABLE p (id INT PRIMARY KEY)');
            $sql->query('CREATE TABLE child (a INT, b INT, CONSTRAINT k FOREIGN KEY(a) REFERENCES p(id))');
            $this->config->setDetectImplicitIndexes(true);
            $cdc = new MysqlCdc($this->config);
            $before = $cdc->initialize();
            $original = $sql->query('SHOW CREATE TABLE child');
            // 在已追平的隔离库模拟没有进入 binlog 的维护。
            $sql->query('SET SESSION sql_log_bin = OFF');
            try {
                $sql->query($maintenance);
                if ($candidate === 'other') {
                    $sql->query('CREATE TABLE other (a INT, KEY k(a))');
                } elseif ($candidate === 'child') {
                    self::assertSame($original, $sql->query('SHOW CREATE TABLE child'));
                }
            } finally {
                $sql->query('SET SESSION sql_log_bin = ON');
            }

            $this->config->setDetectImplicitIndexes(false);
            try {
                $cdc->syncSchema();
                self::fail('不能用未探测的结构覆盖已知来源');
            } catch (BootstrapException $e) {
                self::assertStringContainsString("{$candidate}.k", $e->getMessage());
            }
            self::assertEquals($before, $cdc->getCheckpoint());
            $this->config->setDetectImplicitIndexes(true);
            $fresh = $cdc->syncSchema();
            self::assertSame([$before->file, $before->position], [$fresh->file, $fresh->position]);
            $schema = SchemaRepository::fromCheckpoint($fresh);
            self::assertSame($candidate === 'renamed' ? ['k'] : [], $schema->getTable($db, $candidate)->implicitIndexes);
            if ($candidate === 'child') {
                $sql->query('ALTER TABLE child ADD KEY ab(a,b)');
                $this->consumeTransactions($cdc, 1);
                $schema = SchemaRepository::fromCheckpoint($cdc->getCheckpoint());
                self::assertSame(['k', 'ab'], array_keys($schema->getTable($db, 'child')->indexes()));
            }
        });
    }

    public function testImplicitIndexOriginAcrossInitialSnapshotAndDdlReplay(): void
    {
        $this->withDatabase(function (Connection $sql, string $db): void {
            $cdc = new MysqlCdc($this->config);
            $cdc->initialize();
            $statements = [
                'CREATE TABLE p (id INT PRIMARY KEY)',
                'CREATE TABLE implicit_t (a INT, b INT, CONSTRAINT fk_a FOREIGN KEY (a) REFERENCES p(id))',
                'CREATE TABLE explicit_t (a INT, b INT, KEY fk_b(a), CONSTRAINT fk_b FOREIGN KEY (a) REFERENCES p(id))',
                'CREATE TABLE cloned_t LIKE implicit_t',
                'CREATE TABLE dropped_t (a INT, b INT, CONSTRAINT fk_d FOREIGN KEY (a) REFERENCES p(id))',
                'ALTER TABLE dropped_t DROP FOREIGN KEY fk_d',
            ];
            $continuous = new SchemaRepository();
            foreach ($statements as $ddl) {
                $sql->query($ddl);
                $continuous->apply($db, $ddl);
            }
            $this->consumeTransactions($cdc, count($statements));
            $restored = SchemaRepository::fromCheckpoint((new MysqlCdc($this->config))->initialize());
            $show = static fn(string $name) => $sql->query("SHOW CREATE TABLE {$name}")[0]['Create Table'];
            self::assertSame($show('implicit_t'), str_replace(['explicit_t', 'fk_b'], ['implicit_t', 'fk_a'], $show('explicit_t')));
            $base = $cdc->reset();
            $initial = SchemaRepository::fromCheckpoint($base);
            $this->config->setDetectImplicitIndexes(true);
            self::assertEquals($base, $cdc->initialize());
            $fresh = $cdc->syncSchema();
            self::assertSame([$base->file, $base->position], [$fresh->file, $fresh->position]);
            $detected = SchemaRepository::fromCheckpoint($fresh);
            $reset = $cdc->reset();
            self::assertSame($fresh->schemaMetadata, $reset->schemaMetadata);
            $this->config->setDetectImplicitIndexes(false);
            $reopened = SchemaRepository::fromCheckpoint((new MysqlCdc($this->config))->initialize());
            foreach (['implicit_t' => 'fk_a', 'explicit_t' => 'fk_b', 'cloned_t' => 'fk_a', 'dropped_t' => 'fk_d'] as $name => $key) {
                $known = $name === 'explicit_t' ? [] : [$key];
                foreach ([$restored, $detected, $reopened] as $repo) {
                    self::assertSame($known, $repo->getTable($db, $name)->implicitIndexes, $name);
                }
                // 标准字典看不到来源。仅记录采集能力，不能按名称误删显式索引。
                self::assertSame([], $initial->getTable($db, $name)->implicitIndexes);
                $ddl = "ALTER TABLE {$name} ADD INDEX ab(a,b)";
                $sql->query($ddl);
                $actual = array_column($sql->query("SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS
                    WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='{$name}' ORDER BY INDEX_NAME"), 'INDEX_NAME');
                self::assertSame($known ? ['ab'] : ['ab', $key], $actual, $name);
                foreach ([$continuous, $restored, $initial, $detected, $reopened] as $repository) {
                    $repository->apply($db, $ddl);
                    $indexes = array_keys($repository->getTable($db, $name)->indexes());
                    sort($indexes);
                    self::assertSame($repository === $initial ? ['ab', $key] : $actual, $indexes, $name);
                }
            }
        });
    }

    public function testParallelImplicitIndexDetectionLeavesSourceUntouched(): void
    {
        $this->withDatabase(function (Connection $sql, string $db): void {
            $sql->query('CREATE TABLE p (a INT PRIMARY KEY, b INT, UNIQUE KEY ab(a,b))');
            $sql->query('CREATE TABLE mix (id INT PRIMARY KEY, x INT, y INT, z INT, w INT,
                KEY fw(w), CONSTRAINT fw FOREIGN KEY(w) REFERENCES p(a),
                CONSTRAINT fx FOREIGN KEY(x) REFERENCES p(a),
                CONSTRAINT fzy FOREIGN KEY(z,y) REFERENCES p(a,b))');
            $sql->query('INSERT INTO p VALUES (1,2)');
            $sql->query('INSERT INTO mix VALUES (10,1,2,1,1)');
            for ($i = 0; $i < 30; ++$i) {
                $sql->query("CREATE TABLE `copy``{$i}` LIKE mix");
            }
            $sql->query("SET SESSION sql_quote_show_create = 1, SESSION sql_mode = ''");
            $version = ServerVersion::number($sql->query('SELECT VERSION() AS v')[0]['v']);
            $status = $version >= 80400 ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
            $before = $sql->query($status);
            $definition = $sql->query('SHOW CREATE TABLE mix');
            $rows = $sql->query('SELECT * FROM mix');
            [$columns, $metadata] = (new SchemaSnapshotReader($sql->query(...)))->read($version, true);
            $this->config->setDetectImplicitIndexes(true);
            $cdc = new MysqlCdc($this->config);
            $initial = $cdc->initialize();
            self::assertSame($columns, $initial->tables);
            self::assertSame($metadata, $initial->schemaMetadata);
            self::assertSame($before, $sql->query($status));
            self::assertSame($definition, $sql->query('SHOW CREATE TABLE mix'));
            self::assertSame($rows, $sql->query('SELECT * FROM mix'));
            $schema = SchemaRepository::fromCheckpoint($initial);
            foreach (['mix', 'copy`0', 'copy`29'] as $name) {
                self::assertSame(['fx', 'fzy'], $schema->getTable($db, $name)->implicitIndexes);
            }

            // 真实订阅回放覆盖索引，再复用已被淘汰的索引名。
            $sql->query('ALTER TABLE mix ADD KEY xy(x,y), ADD KEY zyw(z,y,w), ADD KEY wy(w,y)');
            $sql->query('ALTER TABLE mix ADD KEY fx(y)');
            $this->consumeTransactions($cdc, 2);
            $table = SchemaRepository::fromCheckpoint($cdc->getCheckpoint())->getTable($db, 'mix');
            self::assertSame([], $table->implicitIndexes);
            $actual = array_unique(array_column($sql->query('SHOW INDEX FROM mix'), 'Key_name'));
            self::assertEqualsCanonicalizing(['PRIMARY', 'fw', 'xy', 'zyw', 'wy', 'fx'], $actual);
            self::assertEqualsCanonicalizing($actual, array_keys($table->indexes()));
        });
    }

    public function testCompressedImplicitIndexesSurviveSnapshotAndReplay(): void
    {
        $this->withDatabase(function (Connection $sql, string $db): void {
            $sql->query('CREATE TABLE p (id INT PRIMARY KEY)');
            $sql->query('CREATE TABLE ci (a INT, b INT, CONSTRAINT fi FOREIGN KEY(a) REFERENCES p(id))
                ENGINE=InnoDB ROW_FORMAT=COMPRESSED');
            $sql->query('CREATE TABLE ce (a INT, b INT, KEY fe(a), CONSTRAINT fe FOREIGN KEY(a) REFERENCES p(id))
                ENGINE=InnoDB ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8');
            $sql->query('CREATE TABLE ck (a INT, b INT, CONSTRAINT fk FOREIGN KEY(a) REFERENCES p(id))
                ENGINE=InnoDB KEY_BLOCK_SIZE=8');
            $sql->query('CREATE TABLE cloned LIKE ci');
            $sql->query('CREATE TABLE residual (a INT, b INT, CONSTRAINT fr FOREIGN KEY(a) REFERENCES p(id))
                ENGINE=InnoDB ROW_FORMAT=COMPRESSED');
            $sql->query('ALTER TABLE residual DROP FOREIGN KEY fr');
            $sql->query('INSERT INTO p VALUES (1)');
            $sql->query('INSERT INTO ci VALUES (1,2)');
            $sql->query("SET SESSION sql_quote_show_create = 1, SESSION sql_mode = ''");
            $version = ServerVersion::number($sql->query('SELECT VERSION() AS v')[0]['v']);
            $status = $version >= 80400 ? 'SHOW BINARY LOG STATUS' : 'SHOW MASTER STATUS';
            $before = $sql->query($status);
            $definition = $sql->query('SHOW CREATE TABLE ci');
            $rows = $sql->query('SELECT * FROM ci');
            $this->config->setDetectImplicitIndexes(true);
            $initial = (new MysqlCdc($this->config))->initialize();
            $reader = new SchemaSnapshotReader($sql->query(...));
            foreach ([1, 0] as $mode) {
                $sql->query("SET SESSION innodb_strict_mode = {$mode}");
                $settings = 'SELECT @@session.innodb_strict_mode, @@global.innodb_strict_mode';
                $original = $sql->query($settings);
                [, $metadata] = $reader->read($version, true);
                self::assertSame($original, $sql->query($settings));
                self::assertSame($initial->schemaMetadata, $metadata);
            }
            self::assertSame($before, $sql->query($status));
            self::assertSame($definition, $sql->query('SHOW CREATE TABLE ci'));
            self::assertSame($rows, $sql->query('SELECT * FROM ci'));

            $this->config->setDetectImplicitIndexes(false);
            $cdc = new MysqlCdc($this->config);
            $schema = SchemaRepository::fromCheckpoint($cdc->initialize());
            $expected = ['ci' => ['fi'], 'ce' => [], 'ck' => ['fk'], 'cloned' => ['fi'], 'residual' => ['fr']];
            foreach ($expected as $name => $keys) {
                self::assertSame($keys, $schema->getTable($db, $name)->implicitIndexes, $name);
                $sql->query("ALTER TABLE {$name} ADD KEY ab(a,b)");
            }
            $this->consumeTransactions($cdc, count($expected));
            $schema = SchemaRepository::fromCheckpoint($cdc->getCheckpoint());
            foreach ($expected as $name => $keys) {
                $actual = array_unique(array_column($sql->query("SHOW INDEX FROM {$name}"), 'Key_name'));
                self::assertEqualsCanonicalizing($keys ? ['ab'] : ['ab', 'fe'], $actual, $name);
                self::assertEqualsCanonicalizing($actual, array_keys($schema->getTable($db, $name)->indexes()), $name);
            }
        });
    }

    public function testCompressedProbeOnlyNeedsSessionPrivilegeOnStrictRetry(): void
    {
        $this->withDatabase(function (Connection $sql, string $db): void {
            if (!(int) $sql->query('SELECT @@global.innodb_strict_mode AS enabled')[0]['enabled']) {
                self::markTestSkipped('需启用 innodb_strict_mode');
            }
            $user = 'probe_' . bin2hex(random_bytes(6));
            $password = bin2hex(random_bytes(12));
            $sql->query("CREATE USER '{$user}'@'%' IDENTIFIED BY '{$password}'");
            try {
                $sql->query("GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO '{$user}'@'%'");
                $sql->query("GRANT SELECT, CREATE TEMPORARY TABLES ON `{$db}`.* TO '{$user}'@'%'");
                $sql->query('CREATE TABLE ordinary (id INT PRIMARY KEY, v INT, KEY k(v))');
                $this->config->setUser($user);
                $this->config->setPassword($password);
                $this->config->setDetectImplicitIndexes(true);
                $cdc = new MysqlCdc($this->config);
                $before = $cdc->initialize();
                self::assertArrayHasKey('ordinary', $before->tables);
                $sql->query('CREATE TABLE compressed_t (id INT, CONSTRAINT fk FOREIGN KEY(id) REFERENCES ordinary(id))
                    ENGINE=InnoDB ROW_FORMAT=COMPRESSED');
                foreach (['reset', 'initialize'] as $method) {
                    if ($method === 'initialize') {
                        $cdc->clear();
                    }
                    try {
                        $cdc->$method();
                        self::fail('缺少调整会话变量的权限');
                    } catch (BootstrapException $e) {
                        self::assertStringContainsString('compressed_t', $e->getMessage());
                        self::assertSame(1227, $e->getPrevious()?->getCode());
                    }
                    self::assertEquals($method === 'reset' ? $before : null, $cdc->getCheckpoint());
                }
                $this->config->setDetectImplicitIndexes(false);
                self::assertArrayHasKey('compressed_t', $cdc->initialize()->tables);
                $sql->query("GRANT SESSION_VARIABLES_ADMIN ON *.* TO '{$user}'@'%'");
                $this->config->setDetectImplicitIndexes(true);
                $refreshed = SchemaRepository::fromCheckpoint($cdc->syncSchema());
                self::assertSame(['fk'], $refreshed->getTable($db, 'compressed_t')->implicitIndexes);
            } finally {
                $sql->query("DROP USER '{$user}'@'%'");
            }
        });
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testReplicationOnlyAccountResumesAndReconnects(bool $gtid): void
    {
        $this->withDatabase(function (Connection $sql, string $db) use ($gtid): void {
            if ($gtid && $sql->query('SELECT @@gtid_mode AS mode')[0]['mode'] !== 'ON') {
                self::markTestSkipped('需启用 GTID');
            }
            $sql->query('CREATE TABLE p (id INT PRIMARY KEY)');
            $sql->query('INSERT INTO p VALUES (1)');
            $sql->query('CREATE TABLE existing (a INT, b INT, CONSTRAINT fk_a FOREIGN KEY(a) REFERENCES p(id))
                ENGINE=InnoDB ROW_FORMAT=COMPRESSED');
            $this->config->setGtidMode($gtid);
            $reader = clone $this->config;
            $user = 'reader_' . bin2hex(random_bytes(6));
            $password = bin2hex(random_bytes(12));
            $reader->setUser($user);
            $reader->setPassword($password);
            $cdc = new MysqlCdc($reader);
            $sql->query("CREATE USER '{$user}'@'%' IDENTIFIED BY '{$password}'");
            try {
                $sql->query("GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO '{$user}'@'%'");
                try {
                    $cdc->setOnTransaction(static fn() => self::fail())->subscribe(StartupMode::RESUME);
                    self::fail('缺少断点不能自动采集');
                } catch (CheckpointException $e) {
                    self::assertSame(CheckpointError::NOT_FOUND, $e->reason);
                }
                self::assertNull($cdc->getCheckpoint());
                $this->config->setDetectImplicitIndexes(true);
                $initial = (new MysqlCdc($this->config))->initialize();
                self::assertEquals($initial, $cdc->initialize(StartupMode::RESUME));
                $sql->query('CREATE TABLE added (a INT, b INT, CONSTRAINT fk_new FOREIGN KEY(a) REFERENCES p(id))
                    ENGINE=InnoDB ROW_FORMAT=COMPRESSED');
                $this->verifyReaderReconnect($sql, $cdc, $user, $db);
                self::assertSame($gtid, $cdc->getCheckpoint()->gtidSet !== null);
            } finally {
                $sql->query("DROP USER '{$user}'@'%'");
            }
        });
    }

    private function verifyReaderReconnect(Connection $sql, MysqlCdc $cdc, string $user, string $db): void
    {
        $seen = [];
        $attempts = 0;
        $firstEnd = null;
        $cdc->setOnTransaction(static function (Transaction $tx) use ($sql, $cdc, $user, &$seen, &$firstEnd): void {
            $seen[] = $tx->isDdl() ? 'DDL' : $tx->getEvents()[0]->getAfter();
            if (count($seen) === 1) {
                $firstEnd = $tx->getEndPosition();
                // 只中断本用例的专属账号，隔离主备节点间的复制连接。
                $dumps = array_values(array_filter($sql->query('SHOW PROCESSLIST'),
                    static fn(array $row) => $row['User'] === $user && str_starts_with($row['Command'], 'Binlog Dump')));
                self::assertCount(1, $dumps);
                $sql->query('KILL CONNECTION ' . (int) $dumps[0]['Id']);
            } elseif (count($seen) === 5) {
                $cdc->stop();
            }
        })->setOnDisconnect(static function (DisconnectEvent $event) use ($sql, $cdc, $db, &$attempts, &$firstEnd): ReconnectAction {
            self::assertSame(1, ++$attempts, $event->getException()->getMessage());
            self::assertSame(DisconnectPhase::SUBSCRIBE, $event->getPhase());
            $saved = $cdc->getCheckpoint();
            self::assertSame($firstEnd, $saved->position);
            $schema = SchemaRepository::fromCheckpoint($saved);
            self::assertSame(['fk_a'], $schema->getTable($db, 'existing')->implicitIndexes);
            self::assertSame(['fk_new'], $schema->getTable($db, 'added')->implicitIndexes);
            $sql->query('ALTER TABLE existing ADD KEY ab(a,b)');
            $sql->query('ALTER TABLE added RENAME COLUMN a TO parent_id');
            $sql->query('ALTER TABLE added ADD KEY ab(parent_id,b)');
            $sql->query('INSERT INTO added VALUES (1,9)');
            return ReconnectAction::RETRY;
        })->subscribe(StartupMode::RESUME);
        self::assertSame(1, $attempts);
        self::assertSame(['DDL', 'DDL', 'DDL', 'DDL', ['parent_id' => 1, 'b' => 9]], $seen);
        $schema = SchemaRepository::fromCheckpoint($cdc->getCheckpoint());
        foreach (['existing', 'added'] as $name) {
            $keys = array_unique(array_column($sql->query("SHOW INDEX FROM {$name}"), 'Key_name'));
            self::assertSame(['ab'], array_values($keys));
            self::assertSame(['ab'], array_keys($schema->getTable($db, $name)->indexes()));
        }
    }

    private function verifySnapshot(Connection $sql, string $db): void
    {
        $mode = (int) $sql->query('SELECT @@lower_case_table_names AS setting')[0]['setting'];
        $sql->query("CREATE TABLE `Mem``Table` (id INT PRIMARY KEY, a INT, b INT,
            KEY `a``ix` USING BTREE (a), KEY ib (b) USING HASH) ENGINE=MEMORY");
        $sql->query("CREATE TABLE n (id INT PRIMARY KEY, x INT, y INT,
            KEY z USING BTREE (x), KEY a (y) COMMENT 'fake ) USING BTREE') ENGINE=InnoDB");
        $sql->query('CREATE TABLE geo (pt POINT NOT NULL SRID 4326, txt TEXT,
            SPATIAL KEY sx(pt), FULLTEXT KEY ft(txt)) ENGINE=InnoDB');
        $sql->query('CREATE TABLE u (a INT NOT NULL, b INT NOT NULL, UNIQUE KEY z(a), UNIQUE KEY a(b))');
        $sql->query("CREATE TABLE expr (id INT, v VARCHAR(32) COMMENT 'comma, (text)', KEY fx ((lower(v)), id) INVISIBLE)");

        $hashTables = ['hash_innodb' => 'INNODB', 'hash_myisam' => 'MYISAM'];
        foreach ($hashTables as $name => $engine) {
            $sql->query("CREATE TABLE {$name} (a INT, KEY ix (a) USING HASH) ENGINE={$engine}");
        }

        // 达到并发阈值，保留原有不同引擎、索引算法和声明顺序的断言。
        for ($i = 0; $i < 32; ++$i) {
            $sql->query("CREATE TABLE parallel_{$i} (a INT NOT NULL, b INT NOT NULL,
                UNIQUE KEY z USING BTREE (b,a), UNIQUE KEY a (a))");
        }
        $sql->query("SET SESSION sql_quote_show_create = 1, SESSION sql_mode = ''");
        $version = ServerVersion::number($sql->query('SELECT VERSION() AS v')[0]['v']);
        [$columns, $metadata] = (new SchemaSnapshotReader($sql->query(...)))->read($version);
        $initial = (new MysqlCdc($this->config))->initialize();
        self::assertSame($columns, $initial->tables);
        self::assertSame($metadata, $initial->schemaMetadata);
        self::assertSame($mode, $initial->lowerCaseTableNames);
        $changes = ['ALTER TABLE `Mem``Table` ADD extra INT', 'ALTER TABLE n ENGINE=MEMORY', 'ALTER TABLE u ADD extra INT'];
        foreach ($changes as $ddl) {
            $sql->query($ddl);
        }

        // 源端已经变化，重启必须恢复最初的引擎和索引声明。
        $restored = (new MysqlCdc($this->config))->initialize();
        self::assertEquals($initial, $restored);
        $schema = SchemaRepository::fromCheckpoint($restored);
        self::assertSame($initial->schemaMetadata, $schema->snapshot($db)['metadata']);
        self::assertSame($mode === 1, $schema->hasTable(strtoupper($db), 'MEM`TABLE'));
        // 两种引擎都会忽略 USING HASH，恢复后应保留默认算法的语义。
        foreach ($hashTables as $name => $engine) {
            $table = $schema->getTable($db, $name);
            self::assertSame($engine, $table->engine);
            $index = $table->indexes()['ix'];
            self::assertSame(IndexType::BTREE, $index->kind, $engine);
            self::assertFalse($index->explicitAlgorithm, $engine);
        }
        $memory = $schema->getTable($db, 'Mem`Table');
        self::assertSame('MEMORY', $memory->engine);
        self::assertSame(['id', 'a', 'b'], $memory->getColumnNames());
        self::assertFalse($memory->indexes()['PRIMARY']->explicitAlgorithm);
        self::assertTrue($memory->indexes()['a`ix']->explicitAlgorithm);
        self::assertTrue($memory->indexes()['ib']->explicitAlgorithm);
        $n = $schema->getTable($db, 'n');
        self::assertSame('INNODB', $n->engine);
        self::assertTrue($n->indexes()['z']->explicitAlgorithm);
        self::assertFalse($n->indexes()['a']->explicitAlgorithm);
        self::assertSame([null, 'id'], $schema->getTable($db, 'expr')->indexes()['fx']->columns());
        $geo = $schema->getTable($db, 'geo');
        self::assertSame(IndexType::SPATIAL, $geo->indexes()['sx']->kind);
        self::assertSame(IndexType::FULLTEXT, $geo->indexes()['ft']->kind);
        self::assertSame(['z', 'a'], array_keys($schema->getTable($db, 'u')->indexes()));

        foreach ($changes as $ddl) {
            $schema->apply($db, $ddl);
        }
        self::assertSame('PRI', $schema->getTable($db, 'u')->getColumn('a')['COLUMN_KEY']);
        self::assertSame('MEMORY', $schema->getTable($db, 'n')->engine);
        foreach ($sql->query('SELECT TABLE_NAME, INDEX_NAME, INDEX_TYPE FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA = DATABASE()') as $row) {
            $index = $schema->getTable($db, $row['TABLE_NAME'])->indexes()[$row['INDEX_NAME']];
            self::assertSame($row['INDEX_TYPE'], $index->kind->name, $row['TABLE_NAME'] . '.' . $row['INDEX_NAME']);
        }
    }
}
