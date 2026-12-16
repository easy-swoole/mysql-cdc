<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use EasySwoole\MysqlCdc\Config;
use PHPUnit\Framework\TestCase;
use Throwable;

use function Swoole\Coroutine\run;

abstract class MySqlTestCase extends TestCase
{
    protected Config $config;

    protected function setUp(): void
    {
        $port = getenv('CDC_TEST_PORT');
        if ($port === false || $port === '') {
            self::markTestSkipped('请用 CDC_TEST_PORT 指定本机隔离测试实例的端口');
        }
        $port = filter_var($port, FILTER_VALIDATE_INT, ['options' => ['min_range' => 1, 'max_range' => 65535]]);
        if ($port === false) {
            self::fail('CDC_TEST_PORT 必须是 1 到 65535 之间的整数');
        }
        $this->config = new Config([
            'host' => '127.0.0.1',
            'port' => $port,
            'user' => 'root',
            'password' => (string) getenv('CDC_TEST_PASSWORD'),
        ]);
        $ca = getenv('CDC_TEST_CA_FILE');
        if ($ca !== false && $ca !== '') {
            $this->config->setTlsMode('verify_ca');
            $this->config->setTlsCaFile($ca);
        }
    }

    /** 测试进程全部退出订阅后，一并清理临时数据库的辅助文件。 */
    protected function removeCheckpoint(?string $path = null): void
    {
        $path ??= $this->config->getSqlitePath();
        foreach (['', '-wal', '-shm', '.lock'] as $suffix) {
            $file = $path . $suffix;
            if (is_file($file)) {
                unlink($file);
            }
        }
    }

    /** 将协程中的断言失败和异常交回 PHPUnit 处理。 */
    protected function runInCoroutine(callable $test): void
    {
        $failure = null;
        run(static function () use ($test, &$failure): void {
            try {
                $test();
            } catch (Throwable $error) {
                $failure = $error;
            }
        });
        if ($failure !== null) {
            throw $failure;
        }
    }
}
