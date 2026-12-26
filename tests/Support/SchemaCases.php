<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use Generator;

final class SchemaCases
{
    public static function integration(): Generator
    {
        yield from self::cases();
        yield from self::columnPositions();
        yield from self::indexRebinding();
        yield '降序/外键与命名' => [[
            'CREATE TABLE p (id INT PRIMARY KEY)',
            'CREATE TABLE child (a INT,b INT,KEY ab(a DESC,b),CONSTRAINT fk FOREIGN KEY ix(a) REFERENCES p(id))',
            'ALTER TABLE child RENAME INDEX fk TO changed',
            'CREATE TABLE t (a INT,b INT)',
            'ALTER TABLE t ADD CONSTRAINT fkt FOREIGN KEY ixt(a) REFERENCES p(id)',
            'ALTER TABLE t ADD KEY ab(a DESC,b)',
            'ALTER TABLE t ADD KEY tail_desc(a,b DESC)',
            'CREATE TABLE parent_pair(a INT,b INT, PRIMARY KEY(a,b))',
            'CREATE TABLE pair_child(a INT,b INT,KEY ab(a,b DESC),CONSTRAINT pair_fk FOREIGN KEY(a,b) REFERENCES parent_pair(a,b))',
        ]];
        yield '降序/成员删除与改名' => [[
            'CREATE TABLE t (a INT,b VARCHAR(16),c INT,KEY ix(a,b(5) DESC,c ASC), KEY fx ((c+1) DESC))',
            'ALTER TABLE t DROP a, RENAME COLUMN b TO code',
        ]];
        yield '本地/列级检查约束和布尔常量' => [[
            'CREATE TABLE t (id INT PRIMARY KEY, qty INT CONSTRAINT ck_qty CHECK (qty >= 0) NOT NULL,
                n INT, `TRUE` INT, g INT AS (n + TRUE) STORED, f INT AS (n + false), ref_n INT AS (`TRUE` + n))',
            'ALTER TABLE t ADD price INT CONSTRAINT `CHECK` CHECK (price >= 0) NOT ENFORCED AFTER qty,
                ADD CONSTRAINT ck_id CHECK (id > 0) ENFORCED',
        ]];
        yield '本地/版本注释和词法边界' => [[
            "CREATE TABLE t (a INT /*!80000 COMMENT 'a;b' */, b INT /*!80023INVISIBLE*/)",
            '/* note */ /*!90000 ALTER TABLE t DROP a */',
        ]];
        yield '本地/六位版本注释' => [[
            // a 在 8.0 为 4 - id，在 8.4 为 -id。b 的版本号后没有空格，两个版本均为 0 - id。
            'CREATE TABLE t (id INT, a INT AS (/*!080034 - */ id), b INT AS (/*!080400-*/ id))',
        ]];
        yield '本地/排序列名为modify' => [[
            'CREATE TABLE t (id INT, modify INT, x VARCHAR(10))',
            'ALTER TABLE t MODIFY x INT, ADD b INT, ORDER BY id, modify',
        ]];
        yield '本地/分区建表日志' => [[
            'CREATE TABLE p (id INT) START TRANSACTION /*!50100 PARTITION BY HASH (id) PARTITIONS 2 */',
        ]];
        yield '本地/源端版本注释' => [[
            'CREATE TABLE t (id INT, secret INT /*!80023 INVISIBLE */, v INT /*!99999 INVISIBLE */)',
            'ALTER TABLE t ADD flag INT /*!80400 INVISIBLE */ AFTER id',
            '/*!80000 ALTER TABLE t ADD note VARCHAR(32) */',
        ]];
        yield '本地/自动不可见主键日志' => [[
            'CREATE TABLE t (my_row_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT /*!80023 INVISIBLE */, a INT DEFAULT NULL, PRIMARY KEY (my_row_id)) START TRANSACTION',
            'ALTER TABLE t ADD b INT AFTER a',
        ]];
        yield '本地/枚举转义' => [[
            "CREATE TABLE t (a ENUM('a\\nb','a\\\\nb','a''b','a\\rb'), b SET('foo', 'bar'))",
        ]];
        yield '本地/非严格模式变长列容量' => [[
            'CREATE TABLE a (c VARCHAR(16383)) CHARSET latin1',
            'CREATE TABLE b (c VARCHAR(16384)) CHARSET latin1',
            'ALTER TABLE a CONVERT TO CHARACTER SET utf8mb4',
            'ALTER TABLE b CONVERT TO CHARACTER SET utf8mb4',
            'CREATE TABLE t (v VARCHAR(16384), b VARBINARY(65536)) CHARSET utf8mb4',
            'ALTER TABLE t ADD x VARCHAR(65536) CHARSET binary',
            'ALTER TABLE t MODIFY v VARCHAR(4194304), CHANGE b data VARBINARY(16777216)',
        ], 'NO_ENGINE_SUBSTITUTION'];
        yield '本地/源会话模式' => [[
            'CREATE TABLE "t" ("id" INT, "a""b" REAL, "v" ENUM(\'a\\nb\',\'c\'))',
            'ALTER TABLE "t" ADD "q" REAL FIRST',
        ], 'ANSI_QUOTES,NO_BACKSLASH_ESCAPES,REAL_AS_FLOAT'];
        yield '本地/改名和追加同名字段' => [[
            'CREATE TABLE t (a INT, b INT, INDEX ix(a))',
            'ALTER TABLE t CHANGE a z BIGINT, ADD a VARCHAR(10)',
        ]];
        foreach (glob(dirname(__DIR__) . '/fixtures/maxwell/schema/*.sql') as $path) {
            $ddl = file_get_contents($path);
            // 集成测试只能访问当前随机库。原始限定库名另有单元测试覆盖。
            if (basename($path) === 'enum.sql') {
                $ddl = str_replace('`test`.', '', $ddl);
            }
            yield 'Maxwell/schema/' . basename($path) => [[$ddl]];
        }
        $fixtures = dirname(__DIR__) . '/fixtures';
        // 限定在随机测试库中执行，保留原始脚本供离线测试。
        foreach (['create', 'ddl_any', 'ddl_create_if_not_exist', 'ddl_test1', 'ddl_test2', 'ddl_test3'] as $script) {
            $sql = file_get_contents("{$fixtures}/canal/{$script}.sql");
            yield "Canal/{$script}.sql" => [self::canalStatements(str_replace('yushitai_test.', '', $sql))];
        }
        $lowerCase = file_get_contents("{$fixtures}/maxwell/inline/LowerCaseDDLIntegrationTest.json");
        foreach (json_decode($lowerCase, true, 512, JSON_THROW_ON_ERROR) as $method => $statements) {
            yield '大小写/' . $method => [$statements];
        }
        $file = "{$fixtures}/maxwell/inline/DDLIntegrationTest.json";
        $maxwell = json_decode(file_get_contents($file), true, 512, JSON_THROW_ON_ERROR);
        foreach ([
            'testMultiLineSQLWithBlacklists', 'testAlterMultipleColumns', 'testJSON', 'testCreateIfNotExists',
            'testConstraintCheck', 'testModifyAndMoveColumn', 'testPKs', 'testIntX', 'testYearWithLength',
            'testTimeWithLength', 'testDatetimeWithLength', 'testTimestampWithLength', 'testBooleans',
            'testAutosizingColumns', 'testRenameColumn', 'testTableCreate', 'testNonLatinTableCreate',
            'testTableCreateFilter', 'testNonLatinTableCreateFilter', 'testTableRenameFilter',
            'testNonLatinTableRenameFilter', 'testHandleReferencingRenamedColumn', 'testConvertCharset',
        ] as $method) {
            yield "Maxwell/DDLIntegrationTest/{$method}" => [str_replace('shard_1.', '', $maxwell[$method])];
        }
        // 仅执行在两个隔离实例中逐条核验过的单库样例，保留独立的前置表。
        $verified = array_fill_keys(file("{$fixtures}/mysql8.txt", FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES), true);
        foreach (UpstreamCases::cases() as $name => [$statements, $case]) {
            $key = substr($name, 0, strrpos($name, ' ['));
            if (isset($verified[$key])) {
                unset($verified[$key]);
                yield '单库/' . $key => [array_merge($case['setup'] ?? [], $statements)];
            }
        }
        if ($verified) {
            throw new \RuntimeException('找不到数据库对照样例：' . array_key_first($verified));
        }
        foreach (self::canal() as $name => [$statements]) {
            if ($statements !== []) {
                yield $name => [$statements];
            }
        }
    }

    /** 交叉验证原列身份、同名新列的位置和索引长度。每组都由 MySQL 给出最终预期。 */
    private static function indexRebinding(): Generator
    {
        foreach ([
            'INT', 'BIGINT UNSIGNED', 'DECIMAL(12,2)', 'TIMESTAMP(3)', 'BIT(9)', 'VARCHAR(12)',
            "ENUM('a','b')", "SET('a','b')", "ENUM('a','b') CHARACTER SET latin1",
            "SET('a','b') CHARACTER SET latin1",
        ] as $type) {
            $create = "CREATE TABLE t (id INT, a {$type}, tail INT, KEY old_key(a,tail))";
            foreach (['DROP a', 'RENAME COLUMN a TO x', "CHANGE a x {$type}"] as $action) {
                foreach (['FIRST', 'AFTER id', 'AFTER tail'] as $position) {
                    yield "组合/{$type}/{$action}/{$position}" => [[
                        $create,
                        "ALTER TABLE t {$action}, ADD a VARCHAR(64) {$position}, ADD INDEX fresh(a)",
                        'ALTER TABLE t MODIFY a VARCHAR(5) AFTER id, DROP tail, RENAME INDEX fresh TO new_key',
                    ]];
                }
            }
        }
        foreach (['FIRST', 'AFTER id', 'AFTER d'] as $position) {
            foreach (['DROP c', 'CHANGE c flag TINYINT', 'MODIFY c BIGINT UNSIGNED'] as $change) {
                foreach (['ADD UNIQUE KEY uq(x,d)', 'ADD KEY new_idx(x(5),id)', 'RENAME INDEX ix TO ix_old'] as $index) {
                    yield "组合/复合索引/{$position}/{$change}/{$index}" => [[
                        'CREATE TABLE t (id INT PRIMARY KEY, b VARCHAR(32), c INT, d INT, KEY ix(b(7),c))',
                        "ALTER TABLE t CHANGE b x VARCHAR(24) {$position}, {$change}, {$index}",
                    ]];
                }
            }
        }
    }

    /** 178 组位置组合，加上同名交换和引用后续列名。预期列序由实际 MySQL 提供。 */
    private static function columnPositions(): Generator
    {
        $create = 'CREATE TABLE t (a INT,b INT,c INT)';
        foreach (['ac','ca','ax','xa','xy','xyb','axb','bax'] as $columns) {
            $prefixes = ['ALTER TABLE t '];
            foreach (str_split($columns) as $name) {
                $operation = str_contains('abc', $name) ? 'MODIFY' : 'ADD';
                $positions = ['FIRST'];
                foreach (array_diff(['a', 'b', 'c'], [$name]) as $after) {
                    $positions[] = 'AFTER ' . $after;
                }
                $next = [];
                foreach ($prefixes as $prefix) {
                    foreach ($positions as $position) {
                        $next[] = "{$prefix}{$operation} {$name} INT {$position}, ";
                    }
                }
                $prefixes = $next;
            }
            foreach ($prefixes as $sql) {
                $sql = rtrim($sql, ', ');
                yield '列序/' . $sql => [[$create, $sql]];
            }
        }
        yield '列序/交换同类型列名' => [[$create, 'ALTER TABLE t CHANGE a b INT, CHANGE b a INT']];
        yield '列序/引用后续新列名' => [[$create, 'ALTER TABLE t CHANGE a a INT AFTER b_new, CHANGE b b_new INT']];
    }

    public static function cases(): Generator
    {
        foreach (self::examples() as $name => $statements) {
            yield $name => [$statements];
        }
    }

    /** 仅拆分 Canal 这批固定脚本。它们没有字符串内分号，不用于解析用户 SQL。 */
    public static function canalStatements(string $script): array
    {
        return array_values(array_filter(array_map('trim', explode(';', $script)), 'strlen'));
    }

    /** 每组在空库中按顺序执行。上游版本及许可证见 fixtures/README.md。 */
    private static function examples(): Generator
    {
        yield '本地/多次表改名' => [
            'CREATE TABLE t (id INT PRIMARY KEY)',
            'CREATE TABLE occupied (v INT)',
            'ALTER TABLE t RENAME TO tmp, RENAME TO t2',
            'ALTER TABLE t2 RENAME TO occupied, ADD a INT FIRST, RENAME AS t3',
            'ALTER TABLE t3 RENAME TO tmp, RENAME TO t3',
            'ALTER TABLE t3 ADD b INT, RENAME TO occupied, RENAME TO t3',
        ];
        yield '本地/内存表索引算法' => [
            'CREATE TABLE t (id INT PRIMARY KEY, a INT UNIQUE, b INT, c INT, d VARCHAR(32),
                KEY ib USING BTREE (b), KEY ic (c) USING HASH, KEY prefix_idx (d(5))) ENGINE=MEMORY',
            'CREATE INDEX idx_pre USING BTREE ON t(c)',
            'CREATE UNIQUE INDEX idx_post ON t(id,b) USING HASH',
            'ALTER TABLE t RENAME INDEX ib TO ib2, CHANGE b b2 BIGINT, ADD KEY by_name(d)',
            'CREATE TABLE replica LIKE t',
            'ALTER TABLE replica ADD v INT UNIQUE',
        ];
        yield '本地/切换存储引擎' => [
            'CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT, KEY ia USING HASH (a), KEY ib USING BTREE (b)) ENGINE=InnoDB',
            'ALTER TABLE t ADD KEY ic(c) USING HASH, ENGINE=MEMORY',
            'ALTER TABLE t ENGINE=MyISAM, ADD INDEX multi(a,c)',
            'ALTER TABLE t ENGINE=HEAP',
            'ALTER TABLE t ENGINE=InnoDB',
            'CREATE INDEX refused_hash USING HASH ON t(c,id)',
            'ALTER TABLE t ENGINE=MEMORY',
        ];
        yield '本地/索引算法声明位置' => [
            'CREATE TABLE t (a INT NOT NULL, b INT, c INT, PRIMARY KEY USING BTREE (a),
                KEY ib USING HASH (b) USING BTREE, KEY ic USING BTREE (c) USING HASH) ENGINE=MEMORY',
            'ALTER TABLE t ADD UNIQUE INDEX ux USING BTREE (b,c)',
            'ALTER TABLE t ENGINE=InnoDB',
        ];
        yield '本地/空间索引算法' => [
            'CREATE TABLE t (id INT, pt POINT NOT NULL SRID 4326, KEY ip USING RTREE (pt)) ENGINE=InnoDB',
        ];
        yield '本地/内联唯一索引' => [
            'CREATE TABLE t (id SERIAL PRIMARY KEY, a INT, KEY b (a), b INT UNIQUE)',
            'ALTER TABLE t MODIFY b INT UNIQUE',
            'CREATE TABLE other (a INT PRIMARY KEY UNIQUE)',
            'CREATE TABLE auto_null (a INT AUTO_INCREMENT NULL, KEY (a))',
        ];
        yield '本地/先插入同名列' => [
            'CREATE TABLE t (id INT, a INT PRIMARY KEY, KEY old_a (a, id))',
            'ALTER TABLE t CHANGE a x INT, ADD a INT FIRST, ADD INDEX new_x (x)',
            'ALTER TABLE t DROP a, ADD a INT',
        ];
        yield '本地/追加同名列' => [
            'CREATE TABLE t (id INT, a INT PRIMARY KEY)',
            'ALTER TABLE t CHANGE a x INT, ADD a INT, ADD INDEX new_a (a)',
            'ALTER TABLE t DROP x, CHANGE a x INT',
        ];
        yield '本地/同名新列索引长度' => [
            'CREATE TABLE t (a INT PRIMARY KEY, b VARCHAR(8), KEY old_b (b))',
            'ALTER TABLE t CHANGE a x INT, CHANGE b y VARCHAR(8), ADD a VARCHAR(30) FIRST, ADD b VARCHAR(30) FIRST',
        ];
        yield '本地/交换和复用索引名' => [
            'CREATE TABLE t (a INT, b INT, c INT, KEY ix(a,b), KEY iy(c))',
            'ALTER TABLE t RENAME INDEX ix TO iy, RENAME INDEX iy TO ix',
            'ALTER TABLE t RENAME INDEX ix TO iy, DROP KEY iy',
            'ALTER TABLE t RENAME INDEX iy TO old_key, ADD KEY iy(a)',
        ];
        yield '本地/同名新列索引前缀' => [
            'CREATE TABLE t (id INT, a VARCHAR(40), b INT, c DECIMAL(12,2), KEY ia(a(7)), KEY ib(b), KEY ic(c))',
            'ALTER TABLE t DROP a, ADD a VARCHAR(90), DROP b, ADD b TEXT, DROP c, ADD c VARCHAR(30)',
        ];
        yield '本地/索引名称复用' => [
            'CREATE TABLE t (a INT, b INT, KEY a(a))',
            'ALTER TABLE t DROP a, ADD KEY a(b)',
        ];
        yield '本地/字面量和修饰符' => [
            "CREATE TABLE t (a DOUBLE DEFAULT 1e5, b DOUBLE DEFAULT 1.5e-3, c FLOAT DEFAULT .5E+2, d VARCHAR(9) DEFAULT N'abc', e INT ZEROFILL UNSIGNED)",
            "ALTER TABLE t ADD f ENUM(X'61',X'62'), ADD g SET(X'63','d'), ALTER b SET DEFAULT -4e-5",
        ];
        yield '本地/检查约束和排序' => [
            'CREATE TABLE t (id INT, CONSTRAINT ck CHECK (id > 0))',
            'ALTER TABLE t ALTER CHECK ck NOT ENFORCED, ADD b INT',
            'ALTER TABLE t ALTER CONSTRAINT ck ENFORCED, ORDER BY id, b DESC',
            'DROP TABLE t CASCADE',
            'DROP TABLE IF EXISTS t RESTRICT',
        ];
        yield '本地/默认字符集转换' => [
            'CREATE TABLE t (v VARCHAR(30))',
            'ALTER DATABASE READ ONLY = 0',
            'ALTER DATABASE CHARACTER SET latin1 COLLATE latin1_bin',
            'ALTER TABLE t CONVERT TO CHARACTER SET DEFAULT',
            'ALTER TABLE t CONVERT TO CHAR SET utf8mb4',
        ];
        yield '本地/生成列表达式保留原文' => [
            "CREATE TABLE t (id INT, label VARCHAR(10) AS (CASE WHEN id > 0 THEN 'yes' ELSE 'no' END), tail INT)",
            'ALTER TABLE t ADD c INT AFTER label, ADD INDEX ix(label)',
        ];
        yield '本地/跨阶段列属性' => [
            'CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(24), flag INT, ts TIMESTAMP(3) NULL) DEFAULT CHARSET=latin1',
            'ALTER TABLE t ADD v VARCHAR(12) AFTER name, DEFAULT CHARSET=utf8mb4, ALTER COLUMN ts SET DEFAULT (CURRENT_TIMESTAMP(3))',
            'ALTER TABLE t RENAME COLUMN name TO title, ADD name VARCHAR(32) FIRST, ALTER flag SET INVISIBLE',
            'ALTER TABLE t ALTER flag SET DEFAULT (1 + 2), ALTER ts DROP DEFAULT',
            'ALTER TABLE t ALTER flag SET VISIBLE',
        ];
        yield '本地/生成列字符串和JSON' => [
            "CREATE TABLE t (id INT, first_name VARCHAR(10), last_name VARCHAR(10), full_name VARCHAR(30) AS (CONCAT(first_name, ' ', last_name)), price DECIMAL(9,2) AS (id * 1.5) STORED)",
            "ALTER TABLE t ADD payload JSON, ADD user_id VARCHAR(30) AS (payload->>'$.user_id') STORED",
            "ALTER TABLE t ADD label VARCHAR(40) AS (concat('a''b ',first_name,'\\n',last_name)) INVISIBLE",
            'ALTER TABLE t ALTER COLUMN label SET VISIBLE',
        ];
        yield '本地/全文索引与外键' => [
            'CREATE TABLE parent (id VARCHAR(10) PRIMARY KEY)',
            'CREATE TABLE child (v VARCHAR(10), FULLTEXT KEY ft (v), CONSTRAINT fk FOREIGN KEY (v) REFERENCES parent (id))',
            'ALTER TABLE child ADD INDEX covering (v)',
            'CREATE FULLTEXT INDEX ft2 ON child (v)',
        ];
        yield '本地/分区维护和表空间' => [
            'CREATE TABLE t (id INT) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN MAXVALUE)',
            'ALTER TABLE t ALGORITHM=INPLACE, DROP PARTITION p0',
            'ALTER TABLE t DISCARD PARTITION p1,p2 TABLESPACE',
            'CREATE TABLE other (a INT)',
            'ALTER TABLE other DISCARD TABLESPACE',
        ];
        yield '本地/多列同时改名' => [
            'CREATE TABLE t (a INT NOT NULL, b INT NOT NULL, c INT, PRIMARY KEY(a,b), KEY ix(b,c))',
            'ALTER TABLE t CHANGE a b INT NOT NULL, CHANGE b a INT NOT NULL',
            'ALTER TABLE t RENAME COLUMN b TO c, RENAME COLUMN c TO b',
            'ALTER TABLE t ADD x INT AFTER z, CHANGE a z INT NOT NULL',
        ];
        yield '本地/保留唯一键顺序' => [
            'CREATE TABLE t (a INT NOT NULL UNIQUE, b INT NOT NULL UNIQUE)',
            'ALTER TABLE t RENAME INDEX a TO z',
        ];
        yield '本地/分区与列混合' => [
            'CREATE TABLE t (id INT, c CHAR(10)) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (20), PARTITION p1 VALUES LESS THAN MAXVALUE)',
            'ALTER TABLE t REORGANIZE PARTITION p0 INTO (PARTITION p2 VALUES LESS THAN (10), PARTITION p3 VALUES LESS THAN (20))',
            'ALTER TABLE t DROP PARTITION p2,p3',
            'ALTER TABLE t ADD COLUMN v INT FIRST REMOVE PARTITIONING',
            'ALTER TABLE t PARTITION BY LINEAR HASH (id) PARTITIONS 2',
            'ALTER TABLE t ADD PARTITION PARTITIONS 1',
            'ALTER TABLE t TRUNCATE PARTITION ALL',
            'ALTER TABLE t COALESCE PARTITION 1',
        ];
        yield '本地/字符集转换' => [
            'CREATE TABLE t (a TINYTEXT, b TEXT, c MEDIUMTEXT, d LONGTEXT, e VARBINARY(10), f VARCHAR(12) BINARY) DEFAULT CHARSET latin1',
            'ALTER TABLE t ADD x INT, CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin',
            'ALTER TABLE t ADD s VARCHAR(20), ALTER COLUMN x SET INVISIBLE',
            'ALTER TABLE t ALTER COLUMN x SET VISIBLE',
        ];
        yield '本地/生成列与表达式索引' => [
            'CREATE TABLE t (id INT, v VARCHAR(20), a INT GENERATED ALWAYS AS (id + 1) VIRTUAL, b INT AS (id * 2 + 1) STORED, INDEX fx ((lower(v))))',
            'ALTER TABLE t ADD x INT FIRST, ADD UNIQUE KEY ux (id,(upper(v)))',
            'ALTER TABLE t DROP INDEX fx, DROP COLUMN x, RENAME INDEX ux TO uy',
            'ALTER TABLE t DROP COLUMN a, ADD c INT AS (length(v)) STORED',
        ];
        yield '本地/外键与隐式索引' => [
            'CREATE TABLE parent (id INT PRIMARY KEY)',
            'CREATE TABLE child (id INT, p INT, CONSTRAINT fk FOREIGN KEY (p) REFERENCES parent (id) ON DELETE CASCADE)',
            'ALTER TABLE child DROP FOREIGN KEY fk',
            'ALTER TABLE child DROP INDEX fk, ADD KEY ix (p,id), ADD CONSTRAINT fk2 FOREIGN KEY (p) REFERENCES parent(id)',
        ];
        yield '本地/隐式索引替换' => [
            'CREATE TABLE p (id INT PRIMARY KEY)',
            'CREATE TABLE implicit_key (a INT, b INT, CONSTRAINT fk1 FOREIGN KEY (b) REFERENCES p(id))',
            'CREATE TABLE explicit_key (a INT, b INT, INDEX fk2 (b), CONSTRAINT fk2 FOREIGN KEY (b) REFERENCES p(id))',
            'ALTER TABLE implicit_key ADD INDEX ix (b,a)',
            'ALTER TABLE explicit_key ADD INDEX ix (b,a)',
        ];
        yield '本地/空间索引' => [
            'CREATE TABLE t (a INT, pt POINT NOT NULL SRID 4326, SPATIAL INDEX sx(pt))',
            'ALTER TABLE t ADD region GEOMETRYCOLLECTION, ADD x GEOMETRY',
        ];
        yield '本地/连续改表' => [
            "CREATE TABLE accounts (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, old_name VARCHAR(32), note TEXT) ENGINE=InnoDB",
            "ALTER TABLE accounts ADD COLUMN email VARCHAR(64) AFTER id, DROP COLUMN note, RENAME COLUMN old_name TO nickname",
            "ALTER TABLE accounts MODIFY COLUMN nickname VARCHAR(128) FIRST",
            "ALTER TABLE accounts ADD amount DECIMAL(12, 2) NOT NULL DEFAULT -1.25 COMMENT '含,号;及括号()', ADD tags SET('A','B')",
            "ALTER TABLE accounts ADD state ENUM('x','it''s',',') DEFAULT 'x', ADD COLUMN payload JSON",
            'ALTER TABLE accounts CHANGE email mailbox VARCHAR(64) CHARACTER SET latin1 AFTER nickname',
            'ALTER TABLE accounts ADD UNIQUE KEY uq(mailbox), ADD INDEX ix (nickname, amount)',
            'ALTER TABLE accounts RENAME INDEX ix TO ix_amount, RENAME COLUMN amount TO total',
            'CREATE INDEX ix2 ON accounts (mailbox, total)',
            'DROP INDEX ix2 ON accounts',
            'ALTER TABLE accounts DROP KEY uq, DROP COLUMN nickname',
            'ALTER TABLE accounts ALTER COLUMN total SET DEFAULT 3.25, ALGORITHM=INSTANT',
            'ALTER TABLE accounts ALTER total DROP DEFAULT',
            'TRUNCATE TABLE accounts',
            'CREATE TABLE shadow LIKE accounts',
            'RENAME TABLE accounts TO old_table, shadow TO accounts, old_table TO shadow',
            'ALTER TABLE shadow RENAME TO archived',
            'DROP TABLE IF EXISTS archived, accounts, absent',
        ];
        yield '本地/字段顺序与注释' => [
            "CREATE TABLE `订单` (`编号` INT, `a``b` INT, PRIMARY KEY (`a``b`,`编号`)) COMMENT='列,表'",
            "/* ddl */ ALTER TABLE `订单` MODIFY COLUMN `a``b` INT NOT NULL FIRST, -- 换位\n ADD COLUMN `FIRST` VARCHAR(36) AFTER `编号`;",
            "ALTER TABLE `订单` CHANGE COLUMN `a``b` `数值` INT UNSIGNED NOT NULL AFTER `编号`",
        ];
        yield '本地/数据库默认字符集' => [
            'CREATE TABLE original_charset (v VARCHAR(8))',
            'ALTER DATABASE CHARACTER SET latin1',
            'CREATE TABLE changed_charset (v VARCHAR(8))',
            'ALTER TABLE original_charset ADD note TEXT',
        ];
        yield '本地/前缀索引和不可见列' => [
            'CREATE TABLE items (id INT, code VARCHAR(64) NOT NULL, UNIQUE KEY uq(code(12)), enabled BOOL DEFAULT TRUE)',
            'ALTER TABLE items ADD address VARCHAR(255) INVISIBLE, ADD INDEX ix(id, code(5))',
            'ALTER TABLE items DROP id, RENAME INDEX ix TO ix_code',
            'ALTER TABLE items MODIFY code VARCHAR(10) NOT NULL',
        ];
        yield '本地/多表与主键变更' => [
            'CREATE TABLE src (str varchar(255) CHARACTER SET latin1, redrum bigint(20) unsigned) DEFAULT CHARSET latin1',
            'CREATE TABLE dest LIKE src',
            'CREATE TABLE IF NOT EXISTS dest (different INT)',
            'ALTER TABLE dest MODIFY COLUMN str VARCHAR(255) AFTER redrum',
            'CREATE TABLE pk1 (id int(11) unsigned PRIMARY KEY, str VARCHAR(255))',
            'ALTER TABLE pk1 CHANGE id renamed_id INT(11) UNSIGNED',
            'ALTER TABLE pk1 RENAME COLUMN renamed_id TO new_id',
            'ALTER TABLE pk1 DROP PRIMARY KEY, ADD PRIMARY KEY (str)',
            'ALTER TABLE pk1 DROP PRIMARY KEY',
            'CREATE TABLE t (a INT, b VARCHAR(255))',
            'ALTER TABLE t CHANGE COLUMN a a INT AFTER b_new, CHANGE COLUMN b b_new VARCHAR(255)',
            'ALTER TABLE t ADD COLUMN c INT AFTER a_new, CHANGE COLUMN a a_new INT',
            'ALTER TABLE t ADD COLUMN (d VARCHAR(255), e VARCHAR(255), PRIMARY KEY(d))',
            'CREATE TABLE numbers (a INT1, b INT2, c INT3, d INT4, e INT8, f BOOL, g BOOLEAN)',
            'CREATE TABLE times (a TIME(3), b DATETIME(6), c YEAR(4))',
            'ALTER TABLE times ADD COLUMN ts TIMESTAMP(6)',
            'CREATE TABLE flags (a INT, b INT, CHECK (a > b))',
        ];
    }

    public static function canal(): Generator
    {
        foreach (['alter' => 80, 'table' => 39] as $group => $count) {
            $dir = dirname(__DIR__) . '/fixtures/canal/' . $group;
            for ($i = 1; $i <= $count; ++$i) {
                $statements = self::canalStatements(file_get_contents("{$dir}/test_{$i}.sql"));
                $expected = file_get_contents("{$dir}/mysql_{$i}.sql");
                $name = "Canal/{$group}/test_{$i}.sql";
                // table 中部分脚本重复了完整的建表、改名、删表序列，每轮要从空库开始。
                $length = count($statements);
                if ($group === 'table' && $statements !== []) {
                    $starts = array_keys($statements, $statements[0], true);
                    $length = $starts[1] ?? $length;
                }
                $reference = self::mysql8Reference("{$group}/{$i}", $expected);
                $rounds = $length ? array_chunk($statements, $length) : [[]];
                foreach ($rounds as $round => $batch) {
                    $suffix = $round === 0 ? '' : '/round-' . ($round + 1);
                    yield $name . $suffix => [$batch, $reference];
                }
            }
        }
    }

    /** 保留原始 mysql_*.sql，只修正 MySQL 8.4 实测与上游快照不同的列和索引。 */
    private static function mysql8Reference(string $case, string $sql): array
    {
        $sql = match ($case) {
            'alter/3', 'alter/35', 'table/3' => str_replace(
                'timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP', 'timestamp', $sql
            ),
            'alter/11' => str_replace(' DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP', '', $sql),
            'alter/22', 'alter/62', 'alter/65' => str_replace(
                ' NOT NULL DEFAULT CURRENT_TIMESTAMP', ' DEFAULT CURRENT_TIMESTAMP', $sql
            ),
            'alter/64' => str_replace(",\n  UNIQUE KEY `col_onhyboljxa` (`col_slupqsxneh`)", '', $sql),
            default => $sql,
        };
        return self::canalStatements($sql);
    }
}
