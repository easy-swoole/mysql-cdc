<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Buffer\BufferOptions;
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
    #[TestWith([['maxTransactionEvents' => '1']])]
    #[TestWith([['maxTransactionBytes' => null]])]
    #[TestWith([['maxInnerEventBytes' => '5']])]
    #[TestWith([['maxUncompressedTransactionBytes' => '5']])]
    #[TestWith([['tables' => ['t' => true]]])]
    #[TestWith([['excludeTables' => [1]]])]
    #[TestWith([['tempDir' => null]])]
    #[TestWith([['transactionBufferBytes' => '12']])]
    #[TestWith([['serverId' => '1']])]
    #[TestWith([['sqlitePath' => null]])]
    #[TestWith([['allowPartialRowImages' => 'true']])]
    #[TestWith([['checkCascadingForeignKeys' => 0]])]
    #[TestWith([['detectImplicitIndexes' => 'false']])]
    #[TestWith([['compress' => 'true']])]
    public function testRejectsInvalidOptionTypes(array $options): void
    {
        $this->expectException(TypeError::class);
        new Config($options);
    }

    #[TestWith(['maxTransactionEvents'])]
    #[TestWith(['maxTransactionBytes'])]
    #[TestWith(['maxInnerEventBytes'])]
    #[TestWith(['maxUncompressedTransactionBytes'])]
    public function testTransactionLimits(string $key): void
    {
        $config = new Config();
        $get = 'get' . ucfirst($key);
        $set = 'set' . ucfirst($key);
        self::assertSame(0, $config->$get());
        $config->$set(100);
        self::assertSame(100, $config->$get());
        $config->restore([$key => 0]);
        self::assertSame(0, $config->$get());
        try {
            $config->$set(-1);
            self::fail();
        } catch (InvalidArgumentException $error) {
            self::assertStringContainsString($key, $error->getMessage());
        }
        $this->expectException(InvalidArgumentException::class);
        new Config([$key => -1]);
    }

    public function testBufferOptions(): void
    {
        $config = new Config();
        self::assertSame(sys_get_temp_dir(), $config->getTempDir());
        self::assertSame(8 * 1024 * 1024, $config->getTransactionBufferBytes());
        $config->setTempDir('/data/cdc');
        $config->setTransactionBufferBytes(1234);
        self::assertSame('/data/cdc', $config->getTempDir());
        self::assertSame(1234, $config->getTransactionBufferBytes());
        $buffer = BufferOptions::fromConfig($config);
        $config->setTempDir('/other');
        $config->setTransactionBufferBytes(5678);
        self::assertSame('/data/cdc', $buffer->directory);
        self::assertSame(1234, $buffer->bytes);
        $this->expectException(InvalidArgumentException::class);
        new Config(['transactionBufferBytes' => 0]);
    }

    public function testBatchHeartbeat(): void
    {
        $config = new Config(['checkpointInterval' => 20]);
        self::assertSame(1.0, $config->subscriptionHeartbeat());
        $config->setCheckpointBatchSize(3);
        foreach ([20 => 0.1, 200 => 0.2, 5000 => 1.0] as $ms => $expected) {
            $config->setCheckpointInterval($ms);
            self::assertSame($expected, $config->subscriptionHeartbeat());
        }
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

    public function testImplicitIndexDetectionIsOptIn(): void
    {
        $config = new Config();
        self::assertFalse($config->isDetectImplicitIndexes());
        $config->setDetectImplicitIndexes(true);
        self::assertTrue($config->isDetectImplicitIndexes());
        self::assertTrue((new Config(['detectImplicitIndexes' => true]))->isDetectImplicitIndexes());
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
