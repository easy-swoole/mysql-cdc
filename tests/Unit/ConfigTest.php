<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\MysqlCdc;
use InvalidArgumentException;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;
use TypeError;

final class ConfigTest extends TestCase
{
    #[TestWith([['serverId' => '1']])]
    #[TestWith([['sqlitePath' => null]])]
    #[TestWith([['allowPartialRowImages' => 'true']])]
    #[TestWith([['checkCascadingForeignKeys' => 0]])]
    #[TestWith([['checkPendingXa' => 1]])]
    #[TestWith([['compress' => 'true']])]
    public function testRejectsInvalidOptionTypes(array $options): void
    {
        $this->expectException(TypeError::class);
        new Config($options);
    }

    public function testPendingXaCheckIsOptIn(): void
    {
        self::assertFalse((new Config())->isCheckPendingXa());
        self::assertTrue((new Config(['checkPendingXa' => true]))->isCheckPendingXa());
    }

    public function testProtocolCompressionIsOptIn(): void
    {
        self::assertFalse((new Config())->isCompress());
        self::assertTrue((new Config(['compress' => true]))->isCompress());
    }

    #[TestWith([0])]
    #[TestWith([4294967296])]
    #[TestWith([null])]
    public function testEventsRejectInvalidServerId(?int $serverId): void
    {
        $cdc = new MysqlCdc(new Config(['serverId' => $serverId, 'database' => 'db', 'sqlitePath' => ':memory:']));
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('serverId');
        $cdc->events()->current();
    }
}
