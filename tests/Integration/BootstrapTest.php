<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Runtime\SchemaSnapshotReader;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\Mysqli\Protocol\Connection;
use PHPUnit\Framework\Attributes\Group;

#[Group('ddl')]
final class BootstrapTest extends MySqlTestCase
{
    public function testRestoredIndexesFollowTheOriginalDeclarations(): void
    {
        $this->withDatabase($this->verifySnapshot(...));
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
            $count = 0;
            $cdc->setOnTransaction(static function () use ($cdc, &$count, $statements): void {
                if (++$count === count($statements)) {
                    $cdc->stop();
                }
            })->subscribe();
            $restored = SchemaRepository::fromCheckpoint((new MysqlCdc($this->config))->initialize());
            $show = static fn(string $name) => $sql->query("SHOW CREATE TABLE {$name}")[0]['Create Table'];
            self::assertSame($show('implicit_t'), str_replace(['explicit_t', 'fk_b'], ['implicit_t', 'fk_a'], $show('explicit_t')));
            $initial = SchemaRepository::fromCheckpoint($cdc->reset());
            foreach (['implicit_t' => 'fk_a', 'explicit_t' => 'fk_b', 'cloned_t' => 'fk_a', 'dropped_t' => 'fk_d'] as $name => $key) {
                $known = $name === 'explicit_t' ? [] : [$key];
                self::assertSame($known, $restored->getTable($db, $name)->implicitIndexes);
                // 标准字典看不到来源。仅记录采集能力，不能按名称误删显式索引。
                self::assertSame([], $initial->getTable($db, $name)->implicitIndexes);
                $ddl = "ALTER TABLE {$name} ADD INDEX ab(a,b)";
                $sql->query($ddl);
                $actual = array_column($sql->query("SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS
                    WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='{$name}' ORDER BY INDEX_NAME"), 'INDEX_NAME');
                self::assertSame($known ? ['ab'] : ['ab', $key], $actual, $name);
                foreach ([$continuous, $restored, $initial] as $repository) {
                    $repository->apply($db, $ddl);
                    $indexes = array_keys($repository->getTable($db, $name)->indexes());
                    sort($indexes);
                    self::assertSame($repository === $initial ? ['ab', $key] : $actual, $indexes, $name);
                }
            }
        });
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
        self::assertSame([null, 'id'], $schema->getTable($db, 'expr')->indexes()['fx']->columns);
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
