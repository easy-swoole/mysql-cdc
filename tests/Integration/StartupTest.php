<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Integration;

use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use PDO;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;
use Throwable;

final class StartupTest extends MySqlTestCase
{
    protected function setUp(): void
    {
        parent::setUp();
        $this->config->setDatabase('cdc_test');
        $this->config->setServerId(19005);
        $this->config->setTimeout(3.0);
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-startup-'));
    }

    protected function tearDown(): void
    {
        $this->removeCheckpoint();
    }

    public function testOnlyExplicitResetReplacesAnInvalidCheckpoint(): void
    {
        $this->runInCoroutine(function (): void {
            $cdc = new MysqlCdc($this->config);
            $initial = $cdc->initialize();
            self::assertGreaterThan(0, $initial->createdAt);
            self::assertSame($initial->createdAt, $initial->updatedAt);
            self::assertNull($initial->eventTimestamp);
            $db = new PDO('sqlite:' . $this->config->getSqlitePath());
            foreach ([
                "server_uuid = 'another'" => CheckpointError::SERVER_CHANGED,
                "db_name = 'another'" => CheckpointError::DATABASE_CHANGED,
                'binlog_position = 3' => CheckpointError::INVALID_POSITION,
                'binlog_position = 4294967295' => CheckpointError::INVALID_POSITION,
                "binlog_file = 'purged'" => CheckpointError::BINLOG_PURGED,
                "schema_json = '{}'" => CheckpointError::INVALID_SCHEMA,
            ] as $change => $reason) {
                $db->exec("UPDATE cdc_checkpoint SET {$change}");
                $before = $db->query('SELECT * FROM cdc_checkpoint')->fetch(PDO::FETCH_ASSOC);
                foreach ([StartupMode::AUTO, StartupMode::RESUME] as $mode) {
                    try {
                        $cdc->initialize($mode);
                        self::fail("{$mode->name} 意外接受了无效断点：{$change}");
                    } catch (CheckpointException $error) {
                        self::assertSame($reason, $error->reason);
                    }
                    self::assertSame($before, $db->query('SELECT * FROM cdc_checkpoint')->fetch(PDO::FETCH_ASSOC));
                }
                $reset = $cdc->reset();
                self::assertEquals($reset, $cdc->getCheckpoint());
                self::assertSame($initial->serverUuid, $reset->serverUuid);
            }
            $row = $db->query('SELECT schema_json FROM cdc_checkpoint')->fetchColumn();
            $data = json_decode($row, true, 512, JSON_THROW_ON_ERROR);
            $data['lowerCaseTableNames'] = 1 - $initial->lowerCaseTableNames;
            $db->prepare('UPDATE cdc_checkpoint SET schema_json = ?')->execute([json_encode($data, JSON_THROW_ON_ERROR)]);
            try {
                $cdc->initialize();
                self::fail('不应忽略大小写模式变化');
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::CASE_MODE_CHANGED, $error->reason);
            }
            $cdc->clear();
            self::assertNull($cdc->getCheckpoint());
            self::assertEquals($cdc->initialize(), $cdc->getCheckpoint());
        });
    }

    public function testSourceFailureDuringResetLeavesOldSnapshotUsable(): void
    {
        $this->runInCoroutine(function (): void {
            $cdc = new MysqlCdc($this->config);
            $before = $cdc->initialize();
            $this->config->setDatabase('missing_' . bin2hex(random_bytes(8)));
            try {
                $cdc->reset();
                self::fail('无法连接目标库时重置应失败');
            } catch (BootstrapException $error) {
                self::assertNotNull($error->getPrevious());
            }
            $this->config->setDatabase('cdc_test');
            self::assertEquals($before, $cdc->initialize(StartupMode::RESUME));
        });
    }

    public function testActiveGeneratorExcludesOtherCoroutinesAndAllowsReaders(): void
    {
        $this->runInCoroutine(function (): void {
            $owner = new MysqlCdc($this->config);
            $other = new MysqlCdc(clone $this->config);
            $stream = $owner->events();
            // 构造生成器不占用订阅。
            $before = $other->initialize();
            self::assertTrue($stream->valid());
            $done = new Channel(1);
            Coroutine::create(function () use ($owner, $other, $before, $done): void {
                try {
                    foreach ([$owner, $other] as $cdc) {
                        self::assertEquals($before, $cdc->getCheckpoint());
                        $this->assertLocked(fn() => $cdc->events()->current());
                        $this->assertLocked(fn() => $cdc->reset());
                        $this->assertLocked(fn() => $cdc->initialize());
                        $this->assertLocked(fn() => $cdc->clear());
                    }
                    $done->push(true);
                } catch (Throwable $error) {
                    $done->push($error);
                }
            });
            $result = $done->pop(5);
            if ($result instanceof Throwable) {
                throw $result;
            }
            self::assertTrue($result);
            unset($stream);
            self::assertEquals($before, $other->initialize(StartupMode::RESUME));
            self::assertEquals($before, $owner->initialize());
        });
    }

    public function testDifferentSubscriptionsCanReadConcurrently(): void
    {
        $this->runInCoroutine(function (): void {
            $config = clone $this->config;
            $config->setServerId(19006);
            $config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-other-'));
            try {
                $first = (new MysqlCdc($this->config))->events();
                $second = (new MysqlCdc($config))->events();
                self::assertTrue($first->valid());
                self::assertTrue($second->valid());
            } finally {
                unset($second, $first);
                $this->removeCheckpoint($config->getSqlitePath());
            }
        });
    }

    private function assertLocked(callable $operation): void
    {
        try {
            $operation();
            self::fail('活动订阅不能被重复消费、重置或清空');
        } catch (SubscriptionLockedException $error) {
            self::assertNotSame('', $error->getMessage());
        }
    }

    public function testKilledConsumerCanBeReplacedWithoutDeletingLockFile(): void
    {
        // 子进程真正打开复制流后才通知父进程，避免使用固定延时猜测启动进度。
        $worker = <<<'PHP'
require 'vendor/autoload.php';
Swoole\Coroutine\run(function () use ($argv) {
    $config = new EasySwoole\MysqlCdc\Config(json_decode($argv[1], true));
    $config->setPassword((string) getenv('CDC_TEST_PASSWORD'));
    $cdc = new EasySwoole\MysqlCdc\MysqlCdc($config);
    foreach ($cdc->events() as $event) {
        echo "ready\n";
        Swoole\Coroutine::sleep(20);
        break;
    }
});
PHP;
        $path = $this->config->getSqlitePath();
        $params = [
            'host' => '127.0.0.1', 'port' => $this->config->getPort(), 'database' => 'cdc_test',
            'user' => 'root', 'serverId' => 19005, 'sqlitePath' => $path,
        ];
        if (getenv('CDC_TEST_CA_FILE')) {
            $params['tlsMode'] = 'verify_ca';
            $params['tlsCaFile'] = getenv('CDC_TEST_CA_FILE');
        }
        $child = proc_open([PHP_BINARY, '-r', $worker, json_encode($params, JSON_THROW_ON_ERROR)],
            [1 => ['pipe', 'w']], $pipes, dirname(__DIR__, 2));
        self::assertIsResource($child);
        $cdc = new MysqlCdc($this->config);
        try {
            stream_set_timeout($pipes[1], 10);
            self::assertSame("ready\n", fgets($pipes[1]));
            $before = $cdc->getCheckpoint();
            self::assertNotNull($before);
            $this->assertLocked(fn() => $cdc->clear());
        } finally {
            $killed = proc_terminate($child, 9);
            fclose($pipes[1]);
            proc_close($child);
        }
        self::assertTrue($killed);
        self::assertFileExists($path . '.lock');
        $this->runInCoroutine(function () use ($cdc, $before): void {
            $stream = $cdc->events(StartupMode::RESUME);
            self::assertTrue($stream->valid());
            self::assertEquals($before, $cdc->getCheckpoint());
        });
    }
}
