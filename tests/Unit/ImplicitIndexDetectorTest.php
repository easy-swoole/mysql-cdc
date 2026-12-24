<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Runtime\ImplicitIndexDetector;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class ImplicitIndexDetectorTest extends TestCase
{
    private const KEY = ['unique' => false, 'columns' => ['a']];

    private static function detect(\Closure $query, string $table, array $indexes): array
    {
        return ImplicitIndexDetector::detect($query, $table, array_map(SnapshotCodec::decodeIndex(...), $indexes));
    }

    private static function row(string $key, string $column = 'a', int $seq = 1, bool $unique = false): array
    {
        return ['Key_name' => $key, 'Column_name' => $column, 'Seq_in_index' => $seq, 'Non_unique' => (int) !$unique,
            'Index_type' => 'BTREE', 'Collation' => 'A', 'Sub_part' => null];
    }

    private static function snapshot(array $tables): Checkpoint
    {
        return new Checkpoint('source', 'test', 'bin.000001', 4, [], ['tables' => $tables], 0);
    }

    #[TestWith([false, false])]
    #[TestWith([false, true])]
    #[TestWith([true, false])]
    #[TestWith([true, true])]
    public function testRefreshChecksWholeDatabase(bool $known, bool $detected): void
    {
        $old = self::snapshot([
            'first' => ['indexes' => []],
            'previous' => ['indexes' => ['fk' => self::KEY], 'implicitIndexes' => $known ? ['fk'] : []],
        ]);
        $fresh = self::snapshot([
            'other' => ['indexes' => ['uq' => ['unique' => true] + self::KEY]],
            'renamed' => ['indexes' => ['k' => self::KEY]],
        ]);
        if ($known && !$detected) {
            $this->expectException(BootstrapException::class);
            $this->expectExceptionMessage('renamed.k');
        } else {
            $this->expectNotToPerformAssertions();
        }
        SchemaVerifier::verifyRefresh($old, $fresh, $detected);
    }

    public function testNoCandidatesNeedsNoPrivilege(): void
    {
        $indexes = [
            'PRIMARY' => ['unique' => true] + self::KEY,
            'uq' => ['unique' => true] + self::KEY,
            'prefix' => ['prefixes' => [1]] + self::KEY,
            'desc' => ['descending' => [true]] + self::KEY,
            'expr' => ['columns' => ['a', null]] + self::KEY,
            'hash' => ['type' => 'HASH'] + self::KEY,
            'text' => ['type' => 'FULLTEXT'] + self::KEY,
            'geo' => ['type' => 'SPATIAL'] + self::KEY,
        ];
        self::assertSame([], self::detect(static fn() => self::fail(), 't', $indexes));
        $old = self::snapshot(['t' => ['indexes' => ['k' => self::KEY], 'implicitIndexes' => ['k']]]);
        SchemaVerifier::verifyRefresh($old, self::snapshot(['t' => ['indexes' => $indexes]]), false);
        SchemaVerifier::verifyRefresh($old, self::snapshot([]), false);
    }

    public function testDuplicateDefinitionsShareProbeAndKeepOriginalNames(): void
    {
        $commands = [];
        $query = static function (string $sql) use (&$commands) {
            $commands[] = $sql;
            $original = [self::row('0'), self::row('other'), self::row('keep', 'a`b'), self::row('keep', '0', 2)];
            if (count($commands) === 2) {
                return $original;
            }
            if (count($commands) === 4) {
                preg_match_all('/ADD UNIQUE INDEX `([^`]+)`/', $commands[2], $names);
                self::assertCount(2, $names[1]);
                [$a, $b] = $names[1];
                return [$original[1], $original[2], $original[3], self::row($a, unique: true),
                    self::row($b, 'a`b', 1, true), self::row($b, '0', 2, true)];
            }
            return true;
        };
        $found = self::detect($query, 't`1', [
            '0' => self::KEY, 'other' => self::KEY, 'keep' => ['unique' => false, 'columns' => ['a`b', '0']],
        ]);
        self::assertSame(['0'], $found);
        self::assertCount(5, $commands);
        self::assertMatchesRegularExpression('/^CREATE TEMPORARY TABLE `cdc_probe_[a-f0-9]+` LIKE `t``1`$/', $commands[0]);
        $temp = explode(' ', $commands[0])[3];
        self::assertSame("SHOW INDEX FROM {$temp}", $commands[1]);
        self::assertStringStartsWith("ALTER TABLE {$temp} ", $commands[2]);
        self::assertStringContainsString('(`a``b`,`0`)', $commands[2]);
        self::assertSame($commands[1], $commands[3]);
        self::assertSame("DROP TEMPORARY TABLE {$temp}", $commands[4]);
    }

    public function testEachBatchUsesAFreshCopyAndKeepsIndexOrder(): void
    {
        $indexes = $rows = $temps = [];
        for ($i = 0; $i < 33; ++$i) {
            $indexes["k{$i}"] = ['unique' => false, 'columns' => ["c{$i}"]];
            $rows[] = self::row("k{$i}", "c{$i}");
        }
        $current = [];
        $query = static function (string $sql) use ($rows, &$temps, &$current) {
            if (str_starts_with($sql, 'CREATE')) {
                $temps[] = $sql;
                $current = $rows;
            } elseif (str_starts_with($sql, 'ALTER')) {
                preg_match_all('/ADD UNIQUE INDEX `([^`]+)` \(`c(\d+)`\)/', $sql, $matches, PREG_SET_ORDER);
                self::assertCount(count($temps) === 1 ? 31 : 2, $matches);
                foreach ($matches as [, $key, $i]) {
                    $current[$i] = self::row($key, "c{$i}", unique: true);
                }
            } elseif (str_starts_with($sql, 'SHOW')) {
                return $current;
            }
            return true;
        };
        self::assertSame(array_keys($indexes), self::detect($query, 't', $indexes));
        self::assertCount(2, array_unique($temps));
    }

    public function testNoIndexSlotStopsBeforeCreatingTable(): void
    {
        $this->expectException(BootstrapException::class);
        $this->expectExceptionMessage('索引名额');
        self::detect(static fn() => self::fail(), 't', array_fill(0, 64, self::KEY));
    }

    public function testCompressedCopyRestoresModeBeforeInspectingAndAltering(): void
    {
        $commands = [];
        $query = static function (string $sql) use (&$commands) {
            $commands[] = $sql;
            return match (count($commands)) {
                1 => throw new MySqlException('compressed', 3500),
                2 => [['strict_mode' => '1']],
                6 => [self::row('fk')],
                8 => [self::row(explode('`', $commands[6])[3], unique: true)],
                default => true,
            };
        };
        self::assertSame(['fk'], self::detect($query, 'orders', ['fk' => self::KEY]));
        $temp = explode(' ', $commands[0])[3];
        self::assertSame([
            "CREATE TEMPORARY TABLE {$temp} LIKE `orders`",
            'SELECT @@SESSION.innodb_strict_mode AS strict_mode',
            'SET SESSION innodb_strict_mode = OFF',
            $commands[0],
            'SET SESSION innodb_strict_mode = ON',
            "SHOW INDEX FROM {$temp}",
            "ALTER TABLE {$temp} ROW_FORMAT=DYNAMIC, KEY_BLOCK_SIZE=0, ADD UNIQUE INDEX "
                . rtrim($temp, '`') . "_0` (`a`)",
            "SHOW INDEX FROM {$temp}",
            "DROP TEMPORARY TABLE {$temp}",
        ], $commands);
    }

    #[TestWith(['other', ['CREATE']])]
    #[TestWith(['read', ['CREATE', 'SELECT']])]
    #[TestWith(['disabled', ['CREATE', 'SELECT']])]
    #[TestWith(['denied', ['CREATE', 'SELECT', 'OFF']])]
    #[TestWith(['retry', ['CREATE', 'SELECT', 'OFF', 'CREATE', 'ON']])]
    #[TestWith(['restore', ['CREATE', 'SELECT', 'OFF', 'CREATE', 'ON', 'DROP']])]
    #[TestWith(['alter', ['CREATE', 'SHOW', 'ALTER', 'DROP']])]
    #[TestWith(['drop', ['CREATE', 'SHOW', 'ALTER', 'SHOW', 'DROP']])]
    public function testProbeRetriesOnlyInitialCompressionErrorAndPreservesCause(string $failure, array $expected): void
    {
        $steps = [];
        $query = static function (string $sql) use (&$steps, $failure) {
            $step = match ($sql) {
                'SET SESSION innodb_strict_mode = OFF' => 'OFF',
                'SET SESSION innodb_strict_mode = ON' => 'ON',
                default => explode(' ', $sql, 2)[0],
            };
            $steps[] = $step;
            if ($step === 'CREATE') {
                if ($failure === 'other') {
                    throw new MySqlException('other', 1142);
                }
                if (count($steps) === 1 && !in_array($failure, ['alter', 'drop'], true)) {
                    throw new MySqlException('disabled', 3500);
                }
                if ($failure === 'retry') {
                    throw new MySqlException('retry', 3500);
                }
            }
            if ($step === 'SELECT') {
                if ($failure === 'read') {
                    throw new MySqlException('read', 2013);
                }
                return [['strict_mode' => $failure === 'disabled' ? '0' : '1']];
            }
            if ($step === 'OFF' && $failure === 'denied') {
                throw new MySqlException('denied', 1227);
            }
            if ($step === 'ON') {
                throw new MySqlException('restore', 2013);
            }
            if ($step === 'SHOW') {
                $temp = explode('`', $sql)[1];
                return count($steps) === 2 ? [self::row('k')] : [self::row($temp . '_0', unique: true)];
            }
            if ($step === 'ALTER' && $failure === 'alter') {
                throw new MySqlException('alter', 3500);
            }
            if ($step === 'DROP') {
                throw new MySqlException('drop', 3500);
            }
            return true;
        };
        try {
            self::detect($query, 'orders', ['k' => self::KEY]);
            self::fail('探测异常必须上报');
        } catch (BootstrapException $error) {
            self::assertStringContainsString('orders', $error->getMessage());
            self::assertSame($failure, $error->getPrevious()?->getMessage());
        }
        self::assertSame($expected, $steps);
    }

    #[TestWith(['create', 1])]
    #[TestWith(['before', 3])]
    #[TestWith(['alter', 4])]
    #[TestWith(['missing', 5])]
    #[TestWith(['truncated', 5])]
    #[TestWith(['direction', 5])]
    #[TestWith(['unrelated', 5])]
    #[TestWith(['cleanup', 5])]
    public function testFailureNeverReturnsPartialResult(string $failure, int $count): void
    {
        $commands = [];
        $query = static function (string $sql) use ($failure, &$commands) {
            $commands[] = $sql;
            $primary = self::row('PRIMARY', 'id', unique: true);
            if (str_starts_with($sql, 'DROP')) {
                throw new BootstrapException('cleanup');
            }
            if (count($commands) === 1 && $failure === 'create') {
                throw new BootstrapException('create');
            }
            if (count($commands) === 2) {
                return $failure === 'before' ? [$primary] : [$primary, self::row('k')];
            }
            if (count($commands) === 3 && $failure === 'alter') {
                throw new BootstrapException('alter');
            }
            if (count($commands) === 4) {
                preg_match('/ADD UNIQUE INDEX `([^`]+)`/', $commands[2], $match);
                $probe = self::row($match[1], unique: true);
                return match ($failure) {
                    'missing' => [$primary],
                    'direction' => [$primary, ['Collation' => 'D'] + $probe],
                    'truncated' => [$primary, ['Sub_part' => 1] + $probe],
                    'unrelated' => [$probe],
                    default => [$primary, $probe],
                };
            }
            return true;
        };
        try {
            self::detect($query, 't', [
                'PRIMARY' => ['unique' => true, 'columns' => ['id']], 'k' => self::KEY,
            ]);
            self::fail('探测失败不能返回部分结果');
        } catch (BootstrapException $error) {
            if (in_array($failure, ['create', 'alter', 'cleanup'], true)) {
                self::assertSame($failure, $error->getMessage());
            } else {
                self::assertStringContainsString('临时索引', $error->getMessage());
            }
        }
        self::assertCount($count, $commands);
        if ($count > 1) {
            self::assertStringStartsWith('DROP TEMPORARY TABLE ', end($commands));
        }
    }
}
