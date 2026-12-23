<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use PHPUnit\Framework\Attributes\TestWith;

/** S186 至 S190。位置由物理事件长度计算，避免伪造跨事件的采集边界。 */
final class ViewChangeTest extends SubscriptionTestCase
{
    private function group(array $types): array
    {
        $events = [];
        foreach ($types as $type) {
            $events[] = match ($type) {
                'G' => $this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', 101)),
                'V' => $this->nextEvent(EventType::VIEW_CHANGE, 'view'),
                'T' => $this->nextEvent(EventType::TRANSACTION_CONTEXT, 'context'),
                'I' => $this->nextEvent(EventType::IGNORABLE, ''),
                default => $this->query($type),
            };
        }
        return $events;
    }

    #[TestWith([false])]
    #[TestWith([true])]
    public function testCompleteViewAndEmptyConfirmation(bool $beforeWindow): void
    {
        $events = $this->group(['G', 'BEGIN', 'V', 'COMMIT']);
        SchemaVerifier::verifySchema($this->initial, [], self::FILE,
            $beforeWindow ? $this->position : $this->initial->position, $events);
        self::assertEquals($this->initial, $this->store->load());
        $this->consume($events);
        self::assertSame([$this->position], $this->writes());
        self::assertSame('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:101', $this->store->load()->lastGtid);
    }

    #[TestWith([['G', 'V', 'COMMIT']])]
    #[TestWith([['G', 'BEGIN', 'V', 'V', 'COMMIT']])]
    #[TestWith([['G', 'BEGIN', 'V', 'ALTER TABLE t ADD i INT', 'COMMIT']])]
    #[TestWith([['G', 'BEGIN', 'V', 'G']])]
    #[TestWith([['G', 'BEGIN', 'V', 'ROLLBACK']])]
    #[TestWith([['G', 'BEGIN', 'V']])]
    #[TestWith([['G', 'BEGIN', 'V', 'COMMIT', 'T']])]
    #[TestWith([['I']])]
    public function testRejectUnprovenGroup(array $types): void
    {
        $this->expectException(BootstrapException::class);
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $this->position, $this->group($types));
    }

    public function testCannotSpanSnapshotBoundary(): void
    {
        $events = $this->group(['G', 'BEGIN', 'V', 'COMMIT']);
        $this->expectException(BootstrapException::class);
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $events[2]->nextPosition, $events);
    }
}
