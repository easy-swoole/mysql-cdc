<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\DdlOperationType;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\EventReversalException;
use EasySwoole\MysqlCdc\Exception\SqlGenerationException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Sql\TablePlan;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionMetadata;
use PHPUnit\Framework\Attributes\TestWith;

final class SqlTest extends SubscriptionTestCase
{
    public function testPlanIsSharedButChoiceDependsOnTheImageAndSchemaVersion(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('test', 'CREATE TABLE t (id INT PRIMARY KEY, u INT NOT NULL UNIQUE, n INT)');
        $delete = static fn(array $before) => Event::dml(EventType::DELETE, 'test', 't',
            $schema->getTable('test', 't'), $before, null, 123, null);
        $original = $delete(['id' => 1, 'u' => 2]);
        $old = \WeakReference::create($original->getSchema());
        $plan = TablePlan::forTable($old->get());
        self::assertSame([1], $original->toSql()->parameters);
        self::assertSame([2], $original->toSql(locator: ['u'])->parameters);
        self::assertSame([1], $original->toSql()->parameters);
        self::assertSame([2], $delete(['u' => 2])->toSql(['u'])->parameters);
        self::assertSame($plan, TablePlan::forTable($schema->getTable('test', 't')));
        try {
            $delete(['u' => 2])->toSql();
            self::fail('不能沿用上一行的唯一键');
        } catch (SqlGenerationException $error) {
            self::assertSame('NO_LOCATOR', $error->reason);
            unset($error);
        }
        $schema->apply('test', 'ALTER TABLE t DROP PRIMARY KEY');
        self::assertNotSame($plan, TablePlan::forTable($schema->getTable('test', 't')));
        self::assertSame([2], $delete(['id' => 1, 'u' => 2])->toSql(['u'])->parameters);
        self::assertSame([1], $original->toSql()->parameters);
        unset($original);
        self::assertNull($old->get());
    }

    public function testExplicitLocatorOverridesPrimaryForBothDirections(): void
    {
        $event = $this->row('id INT PRIMARY KEY, tenant INT, code INT',
            ['id' => 100, 'tenant' => 7, 'code' => 1], ['id' => 100, 'tenant' => 7, 'code' => 2]);
        $key = ['tenant', 'code'];
        $sql = $event->toSql(locator: $key);
        self::assertSame('UPDATE `test`.`t` SET `code` = ? WHERE `tenant` = ? AND `code` = ?', $sql->sql);
        self::assertSame([2,7,1], $sql->parameters);
        $reverse = $this->tx($event)->toBackEvents()[0];
        self::assertSame([1,7,2], $reverse->toSql($key)->parameters);
        self::assertSame([1,100], $reverse->toSql()->parameters);
        self::assertSame([2,100], $event->toSql()->parameters);
    }

    public function testUniqueColumnsNeedExplicitLocator(): void
    {
        $event = $this->row('a INT NOT NULL,b INT NOT NULL, UNIQUE(b,a)', ['a' => 1,'b' => 2], null);
        self::assertSame([2,1], $event->toSql(['b','a'])->parameters);
        $insert = $this->tx($event)->toBackEvents()[0];
        self::assertSame([1,2], $insert->toSql()->parameters);
        self::assertSame([1], $this->tx($insert)->toBackEvents()[0]->toSql(['a'])->parameters);
        $this->assertNoLocator($event, null);
    }

    #[TestWith([[]])]
    #[TestWith([['missing']])]
    #[TestWith([['id','g']])]
    #[TestWith([['id','n']])]
    #[TestWith([['after_only']])]
    public function testExplicitLocatorCannotFallBackToAvailablePrimaryKey(array $locator): void
    {
        $columns = 'id INT PRIMARY KEY, g INT AS (id+1), n INT, after_only INT';
        $before = ['id' => 1, 'g' => 2, 'n' => null];
        foreach ([null, ['id' => 1, 'n' => 3, 'after_only' => 4]] as $after) {
            $event = $this->row($columns, $before, $after);
            $this->assertNoLocator($event, $locator);
            self::assertStringEndsWith('WHERE `id` = ?', $event->toSql()->sql);
        }
    }

    #[TestWith(['JSON', '{"n":1}'])]
    #[TestWith(['POINT', "\0\0\0\0\1\1\0\0\0" . "\0\0\0\0\0\0\0\0" . "\0\0\0\0\0\0\0\0"])]
    public function testExplicitLocatorRequiresAnExactComparison(string $type, string $value): void
    {
        $event = $this->row("id INT PRIMARY KEY, v {$type}", ['id' => 3, 'v' => $value], null);
        $this->expectException(SqlGenerationException::class);
        $this->expectExceptionMessage('UNSUPPORTED_VALUE');
        $event->toSql(['v']);
    }

    public function testPrefixCannotUseAutomaticLocator(): void
    {
        $event = $this->row('a VARCHAR(10), b INT, PRIMARY KEY(a(3),b)', ['a' => 'abcde','b' => 1], null);
        $this->assertNoLocator($event, null);
    }

    private function assertNoLocator(Event $event, ?array $locator): void
    {
        try {
            $event->toSql($locator);
            self::fail('不能在定位列不可用时生成 SQL');
        } catch (SqlGenerationException $error) {
            self::assertSame('NO_LOCATOR', $error->reason);
        }
    }

    #[TestWith([8])]
    #[TestWith([128])]
    #[TestWith([512])]
    public function testWideDeleteReusesPrimaryKey(int $width): void
    {
        $names = array_map(static fn($i) => 'column' . $i, range(1, $width - 1));
        $event = $this->row('id INT PRIMARY KEY, ' . implode(' INT, ', $names) . ' INT',
            ['id' => 7] + array_fill_keys($names, 0), null);
        for ($i = 0; $i < 5000; ++$i) {
            $sql = $event->toSql();
            if ($sql->sql !== 'DELETE FROM `test`.`t` WHERE `id` = ?' || $sql->parameters !== [7]) {
                self::fail("第 {$i} 次生成的 SQL 或参数有误");
            }
        }
        self::assertSame('DELETE FROM `test`.`t` WHERE `id` = 7', $sql->toPlainText());
    }

    /** S417、S418。共享结构时不复用库表名、值表达式或上次的参数偏移。 */
    public function testInsertColumnsAreSharedAcrossTargetsButNotSchemaChanges(): void
    {
        $schema = new SchemaRepository();
        $schema->apply('test', 'CREATE TABLE src (id INT, `a?``b` VARCHAR(30), g INT AS (id+1) STORED, n INT)');
        $schema->apply('test', 'CREATE TABLE `copy?` LIKE src');
        $table = $schema->getTable('test', 'src');
        $old = Event::dml(EventType::INSERT, 'test', 'src', $table, null,
            ['id' => 1, 'a?`b' => null, 'g' => 2, 'n' => 3], 1, null);
        $first = $old->toSql();
        self::assertSame('INSERT INTO `test`.`src` (`id`, `a?``b`, `n`) VALUES (?, ?, ?)', $first->sql);
        self::assertSame([1, null, 3], $first->parameters);
        self::assertSame('INSERT INTO `test`.`src` (`id`, `a?``b`, `n`) VALUES (1, NULL, 3)', $first->toPlainText());

        $schema->apply('test', 'RENAME TABLE src TO `other?`.`long``name`');
        foreach ([['test', 'copy?'], ['other?', 'long`name']] as [$db, $name]) {
            $shared = $schema->getTable($db, $name);
            self::assertSame($table, $shared);
            $sql = Event::dml(EventType::INSERT, $db, $name, $shared, null,
                ['n' => 8, 'a?`b' => 'X', 'id' => 5], 1, null)->toSql();
            $prefix = $db === 'test' ? 'INSERT INTO `test`.`copy?`' : 'INSERT INTO `other?`.`long``name`';
            $prefix .= ' (`id`, `a?``b`, `n`) VALUES ';
            self::assertSame($prefix . '(?, CONVERT(UNHEX(?) USING utf8mb4), ?)', $sql->sql);
            self::assertSame([5, '58', 8], $sql->parameters);
            self::assertSame($prefix . "(5, CONVERT(UNHEX('58') USING utf8mb4), 8)", $sql->toPlainText());
        }

        $schema->apply('test', 'ALTER TABLE `copy?` ADD z INT FIRST');
        $new = $schema->getTable('test', 'copy?');
        $event = Event::dml(EventType::INSERT, 'test', 'copy?', $new, null,
            ['id' => 4, 'n' => 8, 'a?`b' => null, 'z' => 7], 1, null);
        self::assertSame('INSERT INTO `test`.`copy?` (`z`, `id`, `a?``b`, `n`) VALUES (7, 4, NULL, 8)',
            $event->toSql()->toPlainText());
        self::assertEquals($first, $old->toSql());
        $this->expectException(SqlGenerationException::class);
        $this->expectExceptionMessage('MISSING_VALUE');
        Event::dml(EventType::INSERT, 'test', 'copy?', $new, null, ['id' => 4], 1, null)->toSql();
    }

    /** S419。按结构列序生成宽表 INSERT，弱键不能让已释放的历史表常驻。 */
    #[TestWith([8])]
    #[TestWith([128])]
    #[TestWith([512])]
    public function testWideInsertAndInverseDelete(int $width): void
    {
        $values = range(1, $width);
        $columns = array_map(static fn(int $i) => "c{$i}", $values);
        $row = array_combine($columns, $values);
        $delete = $this->row(implode(' INT, ', $columns) . ' INT', $row, null);
        $ref = \WeakReference::create($delete->getSchema());
        $insert = Event::dml(EventType::INSERT, 'test', 't', $ref->get(), null, array_reverse($row, true), 0, null);
        $expected = 'INSERT INTO `test`.`t` (`' . implode('`, `', $columns) . '`) VALUES (' . implode(', ', $values) . ')';
        $back = $this->tx($delete)->toBackEvents()[0];
        foreach ([$insert, $back, $insert] as $event) {
            $sql = $event->toSql();
            self::assertSame($values, $sql->parameters);
            self::assertSame($expected, $sql->toPlainText());
        }
        unset($event, $back, $delete, $insert);
        self::assertNull($ref->get());
    }

    public function testAssignmentsFollowTableOrderEvenWhenImagesAreReordered(): void
    {
        $event = $this->row('id INT PRIMARY KEY, a INT, ts TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, b INT',
            ['id' => 4, 'a' => 0, 'b' => 0, 'ts' => null],
            ['b' => 2, 'a' => 1, 'id' => 4, 'ts' => null]);
        self::assertSame('UPDATE `test`.`t` SET `a` = ?, `ts` = `ts`, `b` = ? WHERE `id` = ?', $event->toSql()->sql);
        self::assertSame([1, 2, 4], $event->toSql()->parameters);
    }

    public function testNumericColumnNamesStayStringsInBothDirections(): void
    {
        $columns = '`0` INT PRIMARY KEY, `1` INT';
        $insert = $this->row($columns, null, [3, 4]);
        $update = $this->row($columns, [3, 4], [3, 5]);
        [$back, $delete] = $this->tx($insert, $update)->toBackEvents();
        self::assertSame(['0', '1'], $insert->getSchema()->getColumnNames());
        self::assertSame(['0', '1'], $insert->getChangedColumns());
        self::assertSame(['0', '1'], $delete->getChangedColumns());
        self::assertSame(['1'], $update->getChangedColumns());
        self::assertSame(['1'], $back->getChangedColumns());
        self::assertSame([4, 3], $back->toSql()->parameters);
    }

    private function row(
        string $columns, ?array $before, ?array $after, array $beforeMembers = [], array $afterMembers = [],
    ): Event {
        $schema = new SchemaRepository();
        $schema->apply('test', "CREATE TABLE t ({$columns})");
        $type = !$before ? EventType::INSERT : (!$after ? EventType::DELETE : EventType::UPDATE);
        return Event::dml($type, 'test', 't', $schema->getTable('test', 't'), $before, $after, 123, 'source', $beforeMembers, $afterMembers);
    }

    #[TestWith([53, '`s?`'])]
    #[TestWith([54, 'CAST(`s?` AS UNSIGNED)'])]
    #[TestWith([64, 'CAST(`s?` AS UNSIGNED)'])]
    public function testSetLocatorUsesDeclaredWidth(int $width, string $expression): void
    {
        $members = implode(',', array_map(static fn($i) => "'m{$i}'", range(1, $width)));
        $event = $this->row("tenant INT, `s?` SET({$members}), PRIMARY KEY (tenant, `s?`)",
            ['tenant' => 4, 's?' => 'm1'], ['tenant' => 4, 's?' => 'm2'], ['s?' => 1], ['s?' => 2]);
        $sql = $event->toSql();
        self::assertSame(['2', 4, '1'], $sql->parameters);
        $cast = $width === 64 ? "CAST(CAST('%s' AS DECIMAL(20,0)) AS UNSIGNED)" : "CAST('%s' AS UNSIGNED)";
        self::assertSame(sprintf("UPDATE `test`.`t` SET `s?` = {$cast} WHERE `tenant` = 4 AND {$expression} = {$cast}", 2, 1),
            $sql->toPlainText());
        self::assertSame(['1', 4, '2'], $this->tx($event)->toBackEvents()[0]->toSql()->parameters);
    }

    private function tx(Event ...$events): Transaction
    {
        return new Transaction(new TransactionMetadata(null, 1, 1, 'uuid', 'file', 4, 100, 123), $events, []);
    }

    #[TestWith(['FLOAT', 0.0, -0.0])]
    #[TestWith(['DOUBLE', -0.0, 0.0])]
    public function testSignedZeroIsWritableAndReversible(string $type, float $a, float $b): void
    {
        $before = ['id' => 1, 'v' => $a, 'same' => $a];
        $update = $this->row("id INT PRIMARY KEY, v {$type}, same {$type}", $before, ['v' => $b] + $before);
        $back = $this->tx($update)->toBackEvents()[0];
        foreach ([[$update, $b], [$back, $a]] as [$event, $expected]) {
            self::assertSame(['v'], $event->getChangedColumns());
            $sql = $event->toSql();
            self::assertSame(pack('e', $expected), pack('e', $sql->parameters[0]));
            self::assertStringContainsString(fdiv(1.0, $expected) < 0 ? '= -0e0' : '= 0e0', $sql->toPlainText());
        }
    }

    public function testFloatingPointRoundTripAtLowPhpPrecision(): void
    {
        $precision = ini_set('precision', '5');
        $serialize = ini_set('serialize_precision', '6');
        try {
            foreach (['FLOAT' => unpack('g', pack('g', -123.456789))[1], 'DOUBLE' => 1.234567891234567e-105] as $type => $n) {
                $sql = $this->row("n {$type}", null, ['n' => $n])->toSql();
                self::assertSame([$n], $sql->parameters);
                self::assertSame(1, preg_match('/VALUES \(([-0-9.e+]+)\)$/', $sql->toPlainText(), $match));
                self::assertSame($n, (float) $match[1]);
            }
        } finally {
            ini_set('precision', $precision);
            ini_set('serialize_precision', $serialize);
        }
    }

    public function testJsonSpatialAndSignedTime(): void
    {
        $wkb = pack('CVee', 1, 1, 1.0, 2.0);
        $sql = $this->row('a JSON, b JSON, c JSON, p GEOMETRY, t TIME(6)', null, [
            'a' => null, 'b' => 'null', 'c' => '"null"', 'p' => pack('V', 0) . $wkb, 't' => '-123:04:05.000006',
        ])->toSql();
        self::assertSame([null, '6E756C6C', '226E756C6C22', '00000000' . strtoupper(bin2hex($wkb)), '-123:04:05.000006'], $sql->parameters);
        self::assertSame(2, substr_count($sql->sql, ' AS JSON)'));
        self::assertStringContainsString('UNHEX(?), ?)', $sql->sql);
        self::assertStringContainsString("'-123:04:05.000006'", $sql->toPlainText());
    }

    #[TestWith(['DOUBLE', NAN])]
    #[TestWith(['FLOAT', INF])]
    #[TestWith(['DOUBLE', -INF])]
    #[TestWith(["ENUM('','x')", ''])]
    public function testUnsupportedEncoding(string $type, mixed $n): void
    {
        try {
            $this->row("n {$type}", null, ['n' => $n])->toSql();
            self::fail();
        } catch (SqlGenerationException $error) {
            self::assertSame('UNSUPPORTED_VALUE', $error->reason);
        }
    }

    public function testSpatialValueKeepsSridAndCannotLocateRows(): void
    {
        $point = pack('VCVee', 4326, 1, 1, 80, 30);
        $hex = strtoupper(bin2hex($point));
        $sql = $this->row('p POINT SRID 4326', null, ['p' => $point])->toSql();
        self::assertSame([$hex], $sql->parameters);
        self::assertStringContainsString("UNHEX('{$hex}')", $sql->toPlainText());
        try {
            $this->row('p POINT SRID 4326', ['p' => $point], null)->toSql(['p']);
            self::fail('空间字段不能用于定位');
        } catch (SqlGenerationException $error) {
            self::assertSame('UNSUPPORTED_VALUE', $error->reason);
        }
    }

    public function testMultiTableDdlOrder(): void
    {
        $operations = [];
        $this->session->subscribe($this->initial, [
            $this->query('CREATE TABLE a (id INT)'), $this->query('CREATE TABLE c (id INT)'),
            $this->query('RENAME TABLE a TO b, c TO d'), $this->query('DROP TABLE b,d'),
        ], $this->store,
            new SubscriptionOptions(static function (Transaction $tx) use (&$operations): void {
                $operations[] = array_map(static fn($op) => [$op->type, $op->table, $op->newTable],
                    $tx->getEvents()[0]->getDdlOperations());
            }));
        self::assertSame([[DdlOperationType::RENAME_TABLE, 'a', 'b'], [DdlOperationType::RENAME_TABLE, 'c', 'd']], $operations[2]);
        self::assertSame([[DdlOperationType::DROP_TABLE, 'b', null], [DdlOperationType::DROP_TABLE, 'd', null]], $operations[3]);
    }

    public function testInverseOrderAndChangedCompositeKey(): void
    {
        $columns = 'tenant INT, id INT, amount DECIMAL(12,2), PRIMARY KEY(tenant,id)';
        $a = ['tenant' => 7, 'id' => 100, 'amount' => '100.00'];
        $b = ['tenant' => 7, 'id' => 200, 'amount' => '150.00'];
        $tx = $this->tx($this->row($columns, null, $a), $this->row($columns, $a, $b), $this->row($columns, $b, null));
        [$insert, $update, $delete] = $tx->toBackEvents();
        self::assertSame($b, $insert->getAfter());
        self::assertSame($a, $delete->getBefore());
        self::assertSame([7, 100], $delete->toSql()->parameters);
        self::assertNull($update->getSql());
        self::assertSame('source', $tx->getEvents()[1]->getSql());
        self::assertSame([200, '150.00', 7, 100], $tx->getEvents()[1]->toSql()->parameters);
        self::assertSame([100, '100.00', 7, 200], $update->toSql()->parameters);
        self::assertSame("UPDATE `test`.`t` SET `id` = 100, `amount` = CAST('100.00' AS DECIMAL(12,2)) WHERE `tenant` = 7 AND `id` = 200",
            $update->toSql()->toPlainText());
    }

    public function testIncompleteImageAndNoKeyAreIndependent(): void
    {
        $a = $this->row('n INT', null, ['n' => 1]);
        $b = $this->row('id INT PRIMARY KEY, note INT', ['id' => 7], ['id' => 7, 'note' => null]);
        self::assertSame([null, 7], $b->toSql()->parameters);
        try {
            $this->tx($a, $b, $a)->toBackEvents();
            self::fail();
        } catch (EventReversalException $e) {
            self::assertSame(1, $e->eventIndex);
            self::assertSame('INCOMPLETE_IMAGE', $e->reason);
        }
        $inverse = $this->tx($a)->toBackEvents()[0];
        self::assertSame(EventType::DELETE, $inverse->getType());
        $this->expectExceptionMessage('NO_LOCATOR');
        $inverse->toSql();
    }

    /** S422。即使展示值唯一，也不能据此重建历史编号。 */
    #[TestWith(['SET', true])]
    #[TestWith(['SET', false])]
    #[TestWith(['ENUM', true])]
    #[TestWith(['ENUM', false])]
    public function testMemberNumbersRequiredForAssignmentsAndPredicates(string $type, bool $insert): void
    {
        $row = ['m' => 'a'];
        $event = $this->row("m {$type}('a','b') PRIMARY KEY", $insert ? null : $row, $insert ? $row : null);
        try {
            $event->toSql();
            self::fail('缺少原始编号应停止');
        } catch (SqlGenerationException $error) {
            self::assertSame('UNSUPPORTED_VALUE', $error->reason);
        }
    }

    public function testBinarySlotsAndSets(): void
    {
        $event = $this->row("`a?``b` VARBINARY(10), n SET('a','b'), other SET('a','b'), m BIGINT UNSIGNED",
            null, ['a?`b' => "?'\\\0", 'n' => '', 'other' => 'a,b', 'm' => '18446744073709551615'],
            afterMembers: ['n' => 0, 'other' => 3]);
        $sql = $event->toSql();
        self::assertSame(['3F275C00', '0', '3', '18446744073709551615'], $sql->parameters);
        self::assertStringContainsString("`a?``b`", $sql->toPlainText());
        self::assertStringContainsString("UNHEX('3F275C00')", $sql->toPlainText());
        $this->expectException(SqlGenerationException::class);
        $this->row("n SET('','a')", null, ['n' => ''])->toSql();
    }

    public function testGeneratedAndAutomaticColumns(): void
    {
        $columns = 'id INT PRIMARY KEY, n INT, g INT AS (n+1) STORED, ts TIMESTAMP ON UPDATE CURRENT_TIMESTAMP';
        $before = ['id' => 1, 'n' => 2, 'ts' => '2022-05-01 10:00:00', 'g' => 3];
        $sql = $this->row($columns, $before, ['n' => 3, 'g' => 4] + $before)->toSql();
        self::assertSame('UPDATE `test`.`t` SET `n` = ?, `ts` = `ts` WHERE `id` = ?', $sql->sql);
        $this->expectExceptionMessage('NO_WRITABLE_CHANGE');
        $this->row($columns, $before, ['g' => 4] + $before)->toSql();
    }

    #[TestWith(['CHANGE COLUMN a b INT', 'CHANGE_COLUMN'])]
    #[TestWith(['MODIFY a INT', 'MODIFY_COLUMN'])]
    #[TestWith(['TRUNCATE PARTITION ALL', 'TRUNCATE_PARTITION'])]
    #[TestWith(['DROP PARTITION p0,p1', 'DROP_PARTITION'])]
    #[TestWith(['COALESCE PARTITION 2', 'COALESCE_PARTITION'])]
    #[TestWith(['DISCARD TABLESPACE', 'DISCARD_TABLESPACE'])]
    #[TestWith(['IMPORT TABLESPACE', 'IMPORT_TABLESPACE'])]
    #[TestWith(['REORGANIZE PARTITION p1 INTO (PARTITION p2 VALUES LESS THAN (10))', 'REORGANIZE_PARTITION'])]
    public function testDdlOperations(string $clause, string $type): void
    {
        $events = [$this->query('CREATE TABLE t(a INT)'), $this->query('ALTER TABLE t ' . $clause)];
        $this->session->subscribe($this->initial, $events, $this->store,
            new SubscriptionOptions(static function ($tx) use (&$last): void {
                $last = $tx;
            }));
        $event = $last->getEvents()[0];
        self::assertSame($event->getSql(), $event->toSql()->toPlainText());
        $op = $event->getDdlOperations()[0];
        self::assertSame(DdlOperationType::from($type), $op->type);
        self::assertSame(str_contains($clause, ' ALL'), $op->allPartitions);
        self::assertSame($type === 'COALESCE_PARTITION' ? 2 : null, $op->partitionCount);
        $this->expectExceptionMessage('IRREVERSIBLE_DDL');
        $last->toBackEvents();
    }
}
