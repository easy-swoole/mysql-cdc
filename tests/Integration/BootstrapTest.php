<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\SqlGenerationException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\ReconnectAction;
use EasySwoole\MysqlCdc\Runtime\SchemaSnapshotReader;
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
    public function testRestoredColumnsAndPrimaryKeysFollowTheOriginalDeclarations(): void
    {
        $this->withDatabase($this->verifySnapshot(...));
    }

    public function testHiddenGeneratedPrimaryKeysAcrossBatchCaptureAndResume(): void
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

    /** S350。比对字典、顺序回放与重启，真实主键不受 COLUMN_KEY 展示值影响。 */
    public function testPrimaryKeysAgreeAfterRenameLikeAndReload(): void
    {
        $this->withDatabase(function (Connection $sql, string $db): void {
            $sql->query('CREATE TABLE only_unique (id INT NOT NULL UNIQUE, v INT)');
            $sql->query('CREATE TABLE composite (id INT, v INT, PRIMARY KEY(v DESC,id))');
            $keys = ['only_unique' => [], 'composite' => ['v','id']];
            if (ServerVersion::number($sql->query('SELECT VERSION() AS v')[0]['v']) >= 80030) {
                $sql->query('SET SESSION sql_generate_invisible_primary_key = ON');
                $sql->query('CREATE TABLE generated_pk (id INT, v INT) ENGINE=InnoDB');
                $sql->query('SET SESSION sql_generate_invisible_primary_key = OFF');
                $keys['generated_pk'] = ['my_row_id'];
            }
            $cdc = new MysqlCdc($this->config);
            $initial = SchemaRepository::fromCheckpoint($cdc->initialize());
            foreach ($keys as $name => $primary) {
                self::assertSame($primary, $initial->getTable($db, $name)->getPrimaryKey());
                $sql->query("ALTER TABLE {$name} RENAME COLUMN v TO amount");
                $sql->query("CREATE TABLE copy_{$name} LIKE {$name}");
            }
            $remaining = count($keys) * 2;
            $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$remaining): void {
                self::assertTrue($tx->isDdl());
                if (--$remaining === 0) {
                    $cdc->stop();
                }
            })->subscribe(StartupMode::RESUME);
            $restored = (new MysqlCdc($this->config))->initialize(StartupMode::RESUME);
            $fresh = $cdc->syncSchema();
            foreach ([$restored, $fresh] as $saved) {
                $schema = SchemaRepository::fromCheckpoint($saved);
                foreach ($keys as $name => $primary) {
                    $table = $schema->getTable($db, $name);
                    self::assertEquals($table, $schema->getTable($db, "copy_{$name}"));
                    self::assertSame($name === 'composite' ? ['amount','id'] : $primary, $table->getPrimaryKey());
                    self::assertContains('amount', $table->getColumnNames());
                }
            }
            self::assertEquals($fresh->tables, $restored->tables);
            self::assertEquals($fresh->schemaMetadata, $restored->schemaMetadata);
        });
    }

    /** S343。两种来源可以拥有完全相同的列、键名和后续 DDL，最终唯一性却不同。 */
    public function testAmbiguousIndexNamesNeverProvideAutomaticLocators(): void
    {
        $this->withDatabase(function (Connection $sql, string $db): void {
            $sql->query('CREATE TABLE parent (id INT PRIMARY KEY)');
            $sql->query('CREATE TABLE generated_key (a INT NOT NULL,b INT NOT NULL,n INT,
                CONSTRAINT a FOREIGN KEY(a) REFERENCES parent(id))');
            $sql->query('ALTER TABLE generated_key DROP FOREIGN KEY a');
            $sql->query('CREATE TABLE manual_key (a INT NOT NULL,b INT NOT NULL,n INT, KEY a(a))');
            $cdc = new MysqlCdc($this->config);
            $cdc->initialize();
            foreach (['generated_key', 'manual_key'] as $name) {
                foreach (['ADD UNIQUE KEY(a,b)', 'DROP INDEX a'] as $change) {
                    $ddl = "ALTER TABLE {$name} {$change}";
                    $sql->query($ddl);
                    $cdc = new MysqlCdc($this->config);
                    $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, $ddl): void {
                        self::assertTrue($tx->isDdl());
                        self::assertSame($ddl, $tx->getEvents()[0]->getSql());
                        $cdc->stop();
                    })->subscribe(StartupMode::RESUME);
                }
                $schema = SchemaRepository::fromCheckpoint($cdc->getCheckpoint());
                self::assertSame([], $schema->getTable($db, $name)->getPrimaryKey());
            }
            self::assertSame([], $sql->query('SHOW INDEX FROM generated_key'));
            self::assertSame(['a_2','a_2'], array_column($sql->query('SHOW INDEX FROM manual_key'), 'Key_name'));
            $sql->query('INSERT INTO generated_key VALUES(7,8,10),(7,8,20)');
            $sql->query('UPDATE generated_key SET n=11 WHERE n=10');
            $sql->query('INSERT INTO manual_key VALUES(7,8,10)');
            $sql->query('DELETE FROM manual_key');
            $seen = [];
            $cdc->setOnTransaction(static function (Transaction $tx) use ($cdc, &$seen): void {
                $seen[] = $tx->getEvents();
                if (count($seen) === 4) {
                    $cdc->stop();
                }
            })->subscribe(StartupMode::RESUME);
            self::assertCount(1, $seen[1]);
            self::assertSame(['a' => 7, 'b' => 8, 'n' => 11], $seen[1][0]->getAfter());
            foreach ([$seen[1][0], $seen[3][0]] as $event) {
                try {
                    $event->toSql();
                    self::fail('没有主键，不应自动按唯一键定位');
                } catch (SqlGenerationException $error) {
                    self::assertSame('NO_LOCATOR', $error->reason);
                }
            }
            self::assertSame([7,8], $seen[3][0]->toSql(locator: ['a','b'])->parameters);
        });
    }

    /** S348、S410。采集表结构和视图名称只用订阅库 SELECT 及复制权限。 */
    public function testBatchCaptureWithSelectAndReplicationGrants(): void
    {
        $this->withDatabase(function (Connection $sql, string $db): void {
            $sql->query('CREATE TABLE m (a INT, KEY k(a) USING BTREE) ENGINE=MEMORY');
            $sql->query('CREATE TABLE old_table (a INT, KEY k(a)) ENGINE=MyISAM');
            $sql->query('CREATE TABLE compressed (a INT, KEY k(a)) ENGINE=InnoDB ROW_FORMAT=COMPRESSED');
            $sql->query('CREATE TABLE general_space (b INT, a INT, PRIMARY KEY(a,b), KEY k(b)) TABLESPACE innodb_system');
            $sql->query('CREATE VIEW report AS SELECT a FROM m');
            $user = 'capture_' . bin2hex(random_bytes(6));
            $password = bin2hex(random_bytes(16));
            $sql->query("CREATE USER '{$user}'@'%' IDENTIFIED BY '{$password}'");
            try {
                $sql->query("GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{$user}'@'%'");
                $sql->query("GRANT SELECT ON `{$db}`.* TO '{$user}'@'%'");
                $this->config->setUser($user);
                $this->config->setPassword($password);
                $cdc = new MysqlCdc($this->config);
                foreach ([$cdc->initialize(), $cdc->reset(), $cdc->syncSchema()] as $saved) {
                    $schema = SchemaRepository::fromCheckpoint($saved);
                    self::assertSame(['report' => true], $schema->views($db));
                    self::assertFalse($schema->hasTable($db, 'report'));
                    foreach (['m' => 'MEMORY', 'old_table' => 'MYISAM', 'compressed' => 'INNODB'] as $name => $engine) {
                        $table = $schema->getTable($db, $name);
                        self::assertSame($engine, $table->engine);
                        self::assertSame(['a'], $table->getColumnNames());
                        self::assertSame([], $table->getPrimaryKey());
                    }
                    $table = $schema->getTable($db, 'general_space');
                    self::assertSame(['b','a'], $table->getColumnNames());
                    self::assertSame(['a','b'], $table->getPrimaryKey());
                }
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
            self::assertSame(['a','b'], $schema->getTable($db, 'existing')->getColumnNames());
            self::assertSame(['a','b'], $schema->getTable($db, 'added')->getColumnNames());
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
            self::assertSame([], $schema->getTable($db, $name)->getPrimaryKey());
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

        // 覆盖原并发阈值，只有唯一键的表仍无主键。
        for ($i = 0; $i < 32; ++$i) {
            $sql->query("CREATE TABLE parallel_{$i} (a INT NOT NULL, b INT NOT NULL,
                UNIQUE KEY z USING BTREE (b,a), UNIQUE KEY a (a))");
        }
        $sql->query("SET SESSION sql_quote_show_create = 1, SESSION sql_mode = ''");
        [$columns, $metadata] = (new SchemaSnapshotReader($sql->query(...)))->read();
        $initial = (new MysqlCdc($this->config))->initialize();
        self::assertSame($columns, $initial->tables);
        self::assertSame($metadata, $initial->schemaMetadata);
        self::assertSame($mode, $initial->lowerCaseTableNames);
        $changes = ['ALTER TABLE `Mem``Table` ADD extra INT', 'ALTER TABLE n ENGINE=MEMORY', 'ALTER TABLE u ADD extra INT'];
        foreach ($changes as $ddl) {
            $sql->query($ddl);
        }

        // 源端已经变化，重启必须恢复最初的引擎和字段声明。
        $restored = (new MysqlCdc($this->config))->initialize();
        self::assertEquals($initial, $restored);
        $schema = SchemaRepository::fromCheckpoint($restored);
        self::assertSame($initial->schemaMetadata, $schema->snapshot($db)['metadata']);
        self::assertSame($mode === 1, $schema->hasTable(strtoupper($db), 'MEM`TABLE'));
        foreach ($hashTables as $name => $engine) {
            self::assertSame($engine, $schema->getTable($db, $name)->engine);
        }
        self::assertSame('MEMORY', $schema->getTable($db, 'Mem`Table')->engine);
        self::assertSame('INNODB', $schema->getTable($db, 'n')->engine);
        self::assertSame([], $schema->getTable($db, 'u')->getPrimaryKey());
        self::assertSame(['pt','txt'], $schema->getTable($db, 'geo')->getColumnNames());
        self::assertSame(['id','v'], $schema->getTable($db, 'expr')->getColumnNames());
        foreach ($changes as $ddl) {
            $schema->apply($db, $ddl);
        }
        $current = (new MysqlCdc($this->config))->syncSchema();
        self::assertSame($initial->position, $current->position);
        self::assertEquals($schema->snapshot($db), SchemaRepository::fromCheckpoint($current)->snapshot($db));
    }
}
