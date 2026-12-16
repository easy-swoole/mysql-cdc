<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Event;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use UnexpectedValueException;

final class EventTest extends TestCase
{
    #[TestWith([0, '事件头不完整'])]
    #[TestWith([19, '事件长度不匹配'])]
    public function testRejectsInvalidHeader(int $length, string $message): void
    {
        $this->expectException(UnexpectedValueException::class);
        $this->expectExceptionMessage($message);
        new Event(str_repeat("\0", $length));
    }

    public function testDecodesHeaderAndPreservesRawData(): void
    {
        $raw = pack('VCVVVv', 123, Event::WRITE_ROWS, 12, 22, 456, 1) . 'abc';
        $event = new Event($raw);

        self::assertSame(Event::WRITE_ROWS, $event->type);
        self::assertSame(456, $event->nextPosition);
        self::assertSame(12, $event->serverId);
        self::assertSame($raw, $event->raw);
        self::assertSame(123, $event->timestamp);
        self::assertSame(1, $event->flags);
    }
}
