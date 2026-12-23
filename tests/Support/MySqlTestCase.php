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

    /** 由父进程观察实际交付，随后向消费子进程发送 SIGKILL。 */
    protected function killSubscriber(callable $observe, int $pauseAt = -1): void
    {
        $worker = <<<'PHP'
require 'vendor/autoload.php';
Swoole\Coroutine\run(function () use ($argv) {
    $config = new EasySwoole\MysqlCdc\Config(json_decode($argv[1], true));
    $config->setPassword((string) getenv('CDC_TEST_PASSWORD'));
    $cdc = new EasySwoole\MysqlCdc\MysqlCdc($config);
    $cdc->setOnTransaction(function ($tx) use ($argv) {
        $id = $tx->getEvents()[0]->getAfter()['id'];
        echo json_encode([$id, $tx->getEndPosition(), $tx->getGtid()]), "\n";
        if ($id === (int) $argv[2]) {
            // 卡在指定回调内，等待父进程强杀。
            fgets(STDIN);
        }
    })->subscribe(EasySwoole\MysqlCdc\StartupMode::RESUME);
});
PHP;
        $config = [
            'host' => '127.0.0.1', 'user' => 'root', 'database' => 'cdc_test', 'serverId' => 19013,
            'checkpointBatchSize' => $this->config->getCheckpointBatchSize(),
            'checkpointInterval' => $this->config->getCheckpointInterval(),
            'tempDir' => $this->config->getTempDir(),
            'transactionBufferBytes' => $this->config->getTransactionBufferBytes(),
            'port' => $this->config->getPort(), 'sqlitePath' => $this->config->getSqlitePath(),
        ];
        if (getenv('CDC_TEST_CA_FILE')) {
            $config['tlsMode'] = 'verify_ca';
            $config['tlsCaFile'] = getenv('CDC_TEST_CA_FILE');
        }
        $child = proc_open([PHP_BINARY, '-r', $worker, json_encode($config, JSON_THROW_ON_ERROR), (string) $pauseAt],
            [0 => ['pipe', 'r'], 1 => ['pipe', 'w']], $pipes, dirname(__DIR__, 2));
        self::assertIsResource($child);
        try {
            stream_set_timeout($pipes[1], 8);
            $observe($pipes[1]);
        } finally {
            proc_terminate($child, 9);
            fclose($pipes[0]);
            fclose($pipes[1]);
            proc_close($child);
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
