<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Exception\SqlGenerationException;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\Transaction;
use PHPUnit\Framework\Attributes\TestWith;

final class MemberValueTest extends SubscriptionTestCase
{
    private function update(string $types, string $metadata, string $images, int $mask, bool $partial = false): array
    {
        $count = strlen($types);
        $map = pack('Vvv', 1, 0, 1) . "\4test\0\1t\0" . chr($count) . $types . chr(strlen($metadata)) . $metadata . "\0";
        $rows = pack('VvvvCCC', 1, 0, 1, 2, $count, $mask, $mask) . $images;
        return [$this->nextEvent(EventType::TABLE_MAP, $map),
            $this->nextEvent($partial ? EventType::PARTIAL_UPDATE_ROWS : EventType::UPDATE_ROWS, $rows)];
    }

    #[TestWith([false, false])]
    #[TestWith([true, false])]
    #[TestWith([true, true])]
    public function testEmptyMemberIsDistinctFromEmptySet(bool $spill, bool $xa): void
    {
        $session = new SubscriptionSession(buffer: new BufferOptions($spill ? 1 : 8192));
        $this->session->subscribe($this->initial, [$this->query("CREATE TABLE t (id INT PRIMARY KEY, s SET('','x'), n INT)")], $this->store);
        $events = [$this->query($xa ? "XA START X'61',X'',1" : 'BEGIN')];
        foreach ([11, 10] as $n) {
            $images = pack('CVCV', 0, 7, 0, 10) . pack('CVCV', 0, 7, 1, $n);
            array_push($events, ...$this->update("\3\xfe\3", "\xf8\1", $images, 7));
        }
        if ($xa) {
            $events[] = $this->query("XA END X'61',X'',1");
            $events[] = $this->xaPrepare('a');
            $session->subscribe($this->store->load(), $events, $this->store);
            $this->store->close();
            self::assertSame(7, $this->store->pendingXa()[0]['version']);
            $events = [$this->query("XA COMMIT X'61',X'',1")];
        } else {
            $events[] = $this->query('COMMIT');
        }
        $tx = null;
        $session->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions(static function ($item) use (&$tx) {
                $tx = $item;
            }));
        self::assertInstanceOf(Transaction::class, $tx);
        $rows = $tx->getEvents();
        self::assertSame($spill, $rows->isFileBacked());
        self::assertSame('', $rows[0]->getBefore()['s']);
        self::assertSame('', $rows[0]->getAfter()['s']);
        self::assertSame(['s', 'n'], $rows[0]->getChangedColumns());
        self::assertSame(['s'], $rows[1]->getChangedColumns());
        self::assertSame(['1', 11, 7], $rows[0]->toSql()->parameters);
        self::assertSame(['1', 7], $rows[1]->toSql()->parameters);
        $back = $tx->toBackEvents();
        self::assertSame(['0', 7], $back[0]->toSql()->parameters);
        self::assertSame(['0', 10, 7], $back[1]->toSql()->parameters);
    }

    public function testInvalidEnumZeroCannotBeReplayedAsLegalEmptyMember(): void
    {
        $this->session->subscribe($this->initial, [$this->query("CREATE TABLE t (id INT PRIMARY KEY, e ENUM('','x'))")], $this->store);
        $events = [$this->query('BEGIN'), ...$this->update("\3\xfe", "\xf7\1",
            pack('CVC', 0, 7, 0) . pack('CVC', 0, 7, 1), 3), $this->query('COMMIT')];
        $this->session->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions(function (Transaction $tx) {
                $event = $tx->getEvents()[0];
                self::assertSame(['e'], $event->getChangedColumns());
                self::assertSame(['1', 7], $event->toSql()->parameters);
                try {
                    $tx->toBackEvents()[0]->toSql();
                    self::fail();
                } catch (SqlGenerationException $error) {
                    self::assertSame('UNSUPPORTED_VALUE', $error->reason);
                }
            }));
    }

    public function testPartialJsonWithUnsignedSetKeyAndSparseColumns(): void
    {
        $members = implode(',', array_map(static fn($i) => "'m{$i}'", range(1, 64)));
        $this->session->subscribe($this->initial, [$this->query("CREATE TABLE t (s SET($members) PRIMARY KEY, e ENUM('','x'), n INT, j JSON)")], $this->store);
        $json = pack('V', 2) . "\4\0";
        $images = "\2" . str_repeat("\xff", 8) . $json . "\0\0" . pack('P', 0) . "\1" . $json;
        $events = [$this->query('BEGIN'), ...$this->update("\xfe\xfe\3\xf5", "\xf8\10\xf7\1\4", $images, 11, true),
            $this->query('COMMIT')];
        (new SubscriptionSession(allowPartialRowImages: true))->subscribe($this->store->load(), $events, $this->store,
            new SubscriptionOptions(static function (Transaction $tx) {
                $event = $tx->getEvents()[0];
                self::assertSame(['s', 'e'], $event->getChangedColumns());
                self::assertSame(['0', '1', '18446744073709551615'], $event->toSql()->parameters);
                self::assertSame(['18446744073709551615', null, '0'], $tx->toBackEvents()[0]->toSql()->parameters);
            }));
    }
}
