<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\CheckpointProgress;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Config;
use Swoole\Coroutine;
use Swoole\Coroutine\Socket;
use Throwable;

use function Swoole\Coroutine\run;

/** 回环地址模拟最小 MySQL 响应，逐条验证复制请求与起始位置。 */
abstract class ReplicaTestCase extends SubscriptionTestCase
{
    protected const START = 943718400;
    private const OK = "\0\0\0\2\0\0\0";
    private const EOF = "\xfe\0\0\2\0";

    private static function send(Socket $socket, int $sequence, string ...$packets): void
    {
        $data = '';
        foreach ($packets as $packet) {
            $data .= pack('V', strlen($packet) | ($sequence++ << 24)) . $packet;
        }
        self::assertSame(strlen($data), $socket->sendAll($data, 2));
    }

    private static function read(Socket $socket): string
    {
        $header = $socket->recvAll(4, 2);
        self::assertSame(4, strlen($header));
        return $socket->recvAll(unpack('V', $header)[1] & 0xffffff, 2);
    }

    /** 本用例只返回一行短字符串。 */
    private static function sendRow(Socket $socket, array $values): void
    {
        $columns = [chr(count($values))];
        $row = '';
        foreach ($values as $name => $value) {
            $columns[] = "\0\0\0\0" . chr(strlen($name)) . $name . "\0\x0c" . pack('vVCvC', 45, 255, 253, 0, 0) . "\0\0";
            $row .= chr(strlen($value)) . $value;
        }
        array_push($columns, self::EOF, $row, self::EOF);
        self::send($socket, 1, ...$columns);
    }

    protected function respond(Socket $socket, ?array $stream): void
    {
        $hello = "\x0a8.4.0\0" . pack('V', 1) . "12345678\0" . pack('vCvvC', 0xa205, 45, 2, 8, 21)
            . str_repeat("\0", 10) . "abcdefghijkl\0mysql_native_password\0";
        self::send($socket, 0, $hello);
        self::read($socket);
        self::send($socket, 2, self::OK);
        $metadata = $stream === null || isset($stream['executed']) || isset($stream['sameSource']);
        $version = $stream['version'] ?? '8.4.0';
        $legacy = $version === '8.0.25';
        if ($metadata) {
            self::assertStringStartsWith("\x03SET NAMES", self::read($socket));
            self::send($socket, 1, self::OK);
            self::assertStringStartsWith("\x03SELECT VERSION()", self::read($socket));
            self::sendRow($socket, ['uuid' => $stream['uuid'] ?? 'source', 'version' => $version, 'db_name' => 'test',
                'source_id' => '1', 'enabled' => '1', 'log_format' => 'ROW',
                'row_image' => 'FULL', 'lower_case_table_names' => '0', 'row_options' => '', 'compression' => '0']);
            if ($stream !== null) {
                $updates = $legacy ? 'log_slave_updates' : 'log_replica_updates';
                self::assertSame("\x03SELECT @@GLOBAL.gtid_mode AS mode, @@GLOBAL.{$updates} AS log_updates",
                    self::read($socket));
                self::sendRow($socket, ['mode' => 'ON', 'log_updates' => '1']);
            }
            if (isset($stream['executed'])) {
                self::assertStringStartsWith("\x03SELECT @@GLOBAL.gtid_executed", self::read($socket));
                if (isset($stream['duringCheck'])) {
                    $stream['duringCheck']();
                }
                self::sendRow($socket, ['executed' => $stream['executed'], 'purged' => '']);
                if ($stream['executed'] === '') {
                    return;
                }
            }
            self::assertSame("\x03SHOW BINARY LOGS", self::read($socket));
            self::sendRow($socket, ['Log_name' => self::FILE, 'File_size' => (string) $this->position]);
            return;
        }
        self::assertStringStartsWith("\x03SELECT @@server_uuid", self::read($socket));
        self::sendRow($socket, ['uuid' => $stream['uuid'] ?? 'source', 'checksum' => 'NONE', 'version' => $version]);
        if (($stream[3] ?? null) === 'changed') {
            self::assertSame('', $socket->recv(1, 2), 'UUID 不符时应关闭连接，不能发起复制');
            return;
        }
        $prefix = $legacy ? 'master' : 'source';
        self::assertMatchesRegularExpression("/^\x03SET @{$prefix}_binlog_checksum = 'NONE', @{$prefix}_heartbeat_period = [1-9][0-9]*$/D",
            self::read($socket));
        self::send($socket, 1, self::OK);
        [$start, $id, $events] = $stream;
        $command = self::read($socket);
        if (isset($stream['command'])) {
            self::assertSame($stream['command'], $command);
        } else {
            self::assertSame("\x12", $command[0]);
            self::assertSame([$start, (int) ($id === 0), $id], array_values(unpack('Vpos/vflags/Vid', $command, 1)));
            self::assertSame(self::FILE, substr($command, 11));
        }

        $fault = $stream[3] ?? null;
        if ($fault === 'purge' || $fault === 'oversize') {
            $message = $fault === 'purge' ? 'Could not find first log file name in binary log index file'
                : 'log event entry exceeded max_allowed_packet';
            self::send($socket, 1, "\xff" . pack('v', 1236) . '#HY000' . $message);
            return;
        }
        $offset = $fault === 'rotate' ? 4 : $start;
        $rotate = self::event(EventType::ROTATE, pack('P', $offset) . self::FILE, 0, 32);
        // 从非文件头起读时，补发的格式描述 next_position 为 0。用 CRC 样本验证损坏事件时保留算法字节。
        $format = hex2bin(trim(file(__DIR__ . '/../fixtures/binlog/mysql80-crc32.hex')[13]));
        if ($start !== 4) {
            $format = substr_replace($format, pack('V', 0), 13, 4);
        }
        if ($fault === 'crc') {
            $format = substr($format, 0, -4);
            $format[17] = chr(ord($format[17]) & 0xfe);
            $format .= pack('V', crc32($format));
        } else {
            $format = substr($format, 0, -5) . str_repeat("\0", 5);
        }
        $packets = ["\0" . $rotate->raw, "\0" . $format];
        foreach ($events as $event) {
            $packets[] = "\0" . $event->raw;
        }
        $packets[] = self::EOF;
        self::send($socket, 1, ...$packets);
    }

    protected function setUp(): void
    {
        parent::setUp();
        $this->session->subscribe($this->initial, [$this->query('CREATE TABLE t (id INT)')], $this->store, null);
        $this->store->advance(new BinlogPosition(self::FILE, $this->position, 'source'),
            new CheckpointProgress(new BinlogPosition(self::FILE, self::START, 'source'), null));
        $this->store->close();
        $this->position = self::START;
    }

    /** @param list<null|array> $script 元数据连接或期望的起点、serverId、响应事件及故障。 */
    protected function withSource(array $script, callable $test): void
    {
        $failure = null;
        run(function () use ($script, $test, &$failure): void {
            $listener = new Socket(AF_INET, SOCK_STREAM, 0);
            try {
                self::assertTrue($listener->bind('127.0.0.1', 0));
                self::assertTrue($listener->listen());
                $config = new Config(['port' => $listener->getsockname()['port'], 'database' => self::DATABASE,
                    'serverId' => 1234, 'sqlitePath' => $this->store->path, 'timeout' => 2.0]);
                Coroutine::create(function () use ($listener, $script, &$failure): void {
                    try {
                        foreach ($script as $stream) {
                            $socket = $listener->accept(2);
                            self::assertInstanceOf(Socket::class, $socket);
                            try {
                                $this->respond($socket, $stream);
                            } finally {
                                $socket->close();
                            }
                        }
                    } catch (Throwable $error) {
                        $failure ??= $error;
                    }
                });
                $test($config);
            } catch (Throwable $error) {
                $failure ??= $error;
            } finally {
                $listener->close();
            }
        });
        @unlink($this->store->path . '.lock');
        if ($failure !== null) {
            throw $failure;
        }
    }
}
