<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\Binlog\Gtid\PreviousGtids;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\Runtime\SourceInspector;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSources;
use PHPUnit\Framework\TestCase;

final class GtidSetTest extends TestCase
{
    private const A = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';
    private const B = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb';

    public function testMergeHolesAndSeparateTaggedSources(): void
    {
        $a = self::A;
        $b = self::B;
        $set = GtidSet::parse("$a:5:1-3:3-4:8-9,\n$b:2,$a:BLUE:2-3:red:2");
        self::assertSame("$a:1-5:8-9,$a:blue:2-3,$a:red:2,$b:2", (string) $set);
        $before = GtidSet::parse((string) $set);
        $set->add(GtidIdentifier::parse("$a:7"));
        self::assertFalse($set->contains(GtidIdentifier::parse("$a:6")));
        $set->add(GtidIdentifier::parse("$a:6"));
        $set->add(GtidIdentifier::parse("$a:6"));
        self::assertSame("$a:1-9,$a:blue:2-3,$a:red:2,$b:2", (string) $set);
        self::assertSame("$a:6-7", (string) $set->subtract($before));
        self::assertTrue($before->subtract($set)->isEmpty());
        self::assertSame("$a:4:7-8", (string) $set->subtract(GtidSet::parse("$a:1-3:5-6:9:blue:1-4:red:2,$b:1-5")));
    }

    public function testDumpAndPreviousUseTheSameWireIntervals(): void
    {
        $a = self::A;
        $sid = str_repeat("\xaa", 16);
        $body = $sid . pack('P*', 2, 1, 4, 5, 6);
        $simple = pack('P', 1) . $body;
        $tagged = "\1\2\0\0\0\0\0\1" . $sid . "\0" . substr($body, 16)
            . $sid . "\x08blue" . pack('P*', 1, 7, 9);
        foreach (['' => pack('P', 0), "$a:1-3:5" => $simple, "$a:1-3:5,$a:blue:7-8" => $tagged] as $text => $wire) {
            $set = GtidSet::parse($text);
            self::assertSame($wire, PreviousGtids::encode($set));
            self::assertSame($text, (string) PreviousGtids::decode($wire));
            self::assertSame("\x1e" . pack('vVVPV', 4, 12345, 0, 4, strlen($wire)) . $wire,
                ReplicationConnection::gtidCommand($set, 12345));
        }
        $head = pack('P', 1) . $sid;
        foreach ([substr($tagged, 0, -1), $simple . "\0", pack('P', 2 << 56),
            $head . pack('P*', 1, 2, 2), $head . pack('P*', 2, 1, 5, 4, 7)] as $invalid) {
            try {
                PreviousGtids::decode($invalid);
                self::fail('损坏的集合不能作为自动定位依据');
            } catch (BinlogException $e) {
                self::assertNotSame('', $e->getMessage());
            }
        }
    }

    public function testAdmissionChecksBothDifferencesAcrossAllSources(): void
    {
        $a = self::A;
        $b = self::B;
        $d = GtidSet::parse("$a:1-998");
        $p = GtidSet::parse("$a:1-500");
        SourceInspector::verify('B', $d, $d, $p);
        SourceInspector::verify('B', $d, GtidSet::parse("$a:1-1000"), $p);
        foreach ([
            [$d, "$a:1-990", $p, CheckpointError::GTID_MISSING, "$a:991-998"],
            [$d, "$a:1-996:998-1100", $p, CheckpointError::GTID_MISSING, "$a:997"],
            [$d, "$a:1-1200", GtidSet::parse("$a:1-1100"), CheckpointError::BINLOG_PURGED, "$a:999-1100"],
            [GtidSet::parse("$a:1-8:blue:1-3,$b:1-2"), "$a:1-10:red:1-3,$b:1-2",
                new GtidSet(), CheckpointError::GTID_MISSING, "$a:blue:1-3"],
            [GtidSet::parse("$a:1-8:blue:1-3,$b:1-2"), "$a:1-10:blue:1-3,$b:1-3",
                GtidSet::parse("$b:3"), CheckpointError::BINLOG_PURGED, "$b:3"],
        ] as [$covered, $executed, $purged, $reason, $missing]) {
            try {
                SourceInspector::verify('host:3306', $covered, GtidSet::parse($executed), $purged);
                self::fail('候选不满足接续条件');
            } catch (CheckpointException $e) {
                self::assertSame($reason, $e->reason);
                self::assertStringContainsString('host:3306', $e->getMessage());
                self::assertStringContainsString($missing, $e->getMessage());
            }
        }
    }

    public function testFileModeOnlySelectsPrimary(): void
    {
        $config = new Config(['host' => 'a', 'port' => 3306]);
        $config->setStandby([['host' => 'b', 'port' => 3306]]);
        $sources = new SubscriptionSources();
        $sources->select($config, null);
        self::assertSame(['host' => 'a', 'port' => 3306], $sources->address());
        self::assertFalse($sources->next());
    }

    public function testOnlyNextMayBypassLaggingCandidatesWithinOneRound(): void
    {
        $config = new Config(['host' => 'a', 'port' => 3306, 'gtidMode' => true]);
        $config->setStandby([['host' => 'b', 'port' => 3306], ['host' => 'c', 'port' => 3306]]);
        $sources = new SubscriptionSources();
        $sources->select($config, null);
        self::assertFalse($sources->next(true));
        self::assertTrue($sources->next());
        $sources->select($config, null);
        self::assertSame('b', $config->getHost());
        self::assertTrue($sources->next(true));
        $sources->select($config, null);
        self::assertSame('c', $config->getHost());
        self::assertFalse($sources->next());
        $sources->progress();
        self::assertTrue($sources->next());
        $sources->select($config, null);
        self::assertSame('a', $config->getHost());
        $sources->retry();
        self::assertFalse($sources->next(true));
    }
}
