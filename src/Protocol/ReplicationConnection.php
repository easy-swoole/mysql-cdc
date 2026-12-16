<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Protocol;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\Mysqli\Protocol\Authenticator;
use EasySwoole\Mysqli\Protocol\Deadline;
use EasySwoole\Mysqli\Protocol\PacketStream;
use EasySwoole\Mysqli\Protocol\ResultDecoder;
use EasySwoole\Mysqli\Protocol\TlsOptions;
use RuntimeException;

/** @internal 在此封装 mysqli 内部传输接口。每个实例独占一个复制会话。 */
final class ReplicationConnection
{
    private PacketStream $stream;

    public function __construct(private readonly Config $config)
    {
        $this->stream = new PacketStream();
    }

    /** @return \Generator<int, Event> */
    public function events(Checkpoint $checkpoint, int $serverId): \Generator
    {
        $timeout = $this->config->getTimeout();
        try {
            $this->connect();
            $this->verifySource($checkpoint->serverUuid);
            // 心跳周期使用纳秒，读取超时按每个完整报文分别计算。
            $heartbeat = (int) (min($timeout / 2, 30.0) * 1_000_000_000);
            $sql = "SET @master_binlog_checksum = @@global.binlog_checksum, @master_heartbeat_period = {$heartbeat}";
            $this->send("\x03" . $sql);
            $ok = $this->read();
            if (($ok[0] ?? '') !== "\0") {
                throw new RuntimeException('复制会话初始化失败');
            }
            ResultDecoder::parseOk($ok);

            // COM_BINLOG_DUMP：下一读取位置、阻塞模式、客户端编号、日志文件名。
            $this->send("\x12" . pack('VvV', $checkpoint->position, 0, $serverId) . $checkpoint->file);
            while (true) {
                $packet = $this->read();
                if (($packet[0] ?? '') !== "\0") {
                    throw new RuntimeException('Binlog 流意外结束或收到未知响应');
                }
                yield new Event(substr($packet, 1));
            }
        } finally {
            $this->stream->close();
        }
    }

    private function connect(): void
    {
        $deadline = Deadline::after($this->config->getMaxConnectTime());
        [$tls, $name] = TlsOptions::handshakeConfiguration($this->config);
        $this->stream->connect($this->config->getHost(), $this->config->getPort(), $deadline, $tls !== null);
        $handshake = $this->stream->readPacket($deadline, 'handshake');
        $auth = new Authenticator(
            $this->config,
            $this->stream,
            self::checkError(...),
            ResultDecoder::parseOk(...),
        );
        $auth->authenticateWithOptions($handshake, $deadline, $tls, $name);
    }

    /** 防止代理将复制会话分配到与元数据查询不同的实例。 */
    private function verifySource(string $uuid): void
    {
        $this->send("\x03SELECT @@server_uuid AS uuid");
        if ($this->read() !== "\x01") {
            throw new RuntimeException('复制连接未返回源库标识');
        }
        $column = ResultDecoder::parseColumn($this->read());
        $this->expectEof();
        $row = ResultDecoder::parseTextRow($this->read(), [$column]);
        $this->expectEof();
        if ($row['uuid'] !== $uuid) {
            throw new RuntimeException('复制连接与断点所属 MySQL 实例不一致');
        }
    }

    private function expectEof(): void
    {
        $packet = $this->read();
        if (strlen($packet) !== 5 || $packet[0] !== "\xfe") {
            throw new RuntimeException('源库标识查询响应格式异常');
        }
    }

    private function send(string $command): void
    {
        $this->stream->beginCommand();
        $this->stream->writePacket($command, Deadline::after($this->config->getTimeout()), 'replication');
    }

    private function read(): string
    {
        $packet = $this->stream->readPacket(Deadline::after($this->config->getTimeout()), 'replication');
        self::checkError($packet, 'replication');
        return $packet;
    }

    private static function checkError(string $packet, string $context): void
    {
        $error = ResultDecoder::parseError($packet);
        if ($error !== null) {
            [$code, $message] = $error;
            throw new RuntimeException("{$context}: {$message}", $code);
        }
    }
}
