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
    #[TestWith([['checkpointBatchSize' => '10']])]
    #[TestWith([['checkpointInterval' => null]])]
    #[TestWith([['serverId' => '1']])]
    #[TestWith([['sqlitePath' => null]])]
    #[TestWith([['allowPartialRowImages' => 'true']])]
    #[TestWith([['checkCascadingForeignKeys' => 0]])]
    #[TestWith([['compress' => 'true']])]
    public function testRejectsInvalidOptionTypes(array $options): void
    {
        $this->expectException(TypeError::class);
        new Config($options);
    }

    public function testCheckpointPolicy(): void
    {
        $config = new Config();
        self::assertSame(1, $config->getCheckpointBatchSize());
        self::assertSame(1000, $config->getCheckpointInterval());
        $config->setCheckpointBatchSize(7);
        $config->setCheckpointInterval(25);
        self::assertSame([7, 25], [$config->getCheckpointBatchSize(), $config->getCheckpointInterval()]);
        $config->restore(['checkpointBatchSize' => 3, 'checkpointInterval' => 10]);
        self::assertSame([3, 10], [$config->getCheckpointBatchSize(), $config->getCheckpointInterval()]);
    }

    #[TestWith(['checkpointBatchSize', 0])]
    #[TestWith(['checkpointInterval', -1])]
    public function testCheckpointPolicyRequiresPositiveValues(string $key, int $value): void
    {
        $this->expectException(InvalidArgumentException::class);
        new Config([$key => $value]);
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
