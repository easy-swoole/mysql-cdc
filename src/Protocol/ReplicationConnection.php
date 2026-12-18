<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Protocol;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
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

    public function close(): void
    {
        $this->stream->close();
    }

    /** @return \Generator<int, Event> */
    public function events(Checkpoint $checkpoint, int $serverId, float $maxHeartbeat = 30.0): \Generator
    {
        $timeout = $this->config->getTimeout();
        try {
            $this->connect();
            // 心跳周期使用纳秒，读取超时按每个完整报文分别计算。
            $heartbeat = (int) (min($timeout / 2, $maxHeartbeat) * 1_000_000_000);
            $sql = "SET @master_binlog_checksum = @@global.binlog_checksum, @master_heartbeat_period = {$heartbeat}";
            $this->send("\x03" . $sql);
            $ok = $this->read();
            if (($ok[0] ?? '') !== "\0") {
                throw new RuntimeException('复制会话初始化失败');
            }
            ResultDecoder::parseOk($ok);
            $decoder = new EventDecoder($this->verifySource($checkpoint->serverUuid));

            // COM_BINLOG_DUMP：下一读取位置、阻塞模式、客户端编号、日志文件名。
            $this->send("\x12" . pack('VvV', $checkpoint->position, 0, $serverId) . $checkpoint->file);
            while (true) {
                $packet = $this->read();
                if (($packet[0] ?? '') !== "\0") {
                    throw new RuntimeException('Binlog 流意外结束或收到未知响应');
                }
                yield $decoder->decode(substr($packet, 1));
            }
        } finally {
            $this->close();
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
    private function verifySource(string $uuid): Checksum
    {
        $this->send("\x03SELECT @@server_uuid AS uuid, @master_binlog_checksum AS checksum");
        if ($this->read() !== "\x02") {
            throw new RuntimeException('复制连接未返回源库标识');
        }
        $columns = [ResultDecoder::parseColumn($this->read()), ResultDecoder::parseColumn($this->read())];
        $this->expectEof();
        $row = ResultDecoder::parseTextRow($this->read(), $columns);
        $this->expectEof();
        if ($row['uuid'] !== $uuid) {
            throw new RuntimeException('复制连接与断点所属 MySQL 实例不一致');
        }
        return match ($row['checksum']) {
            'CRC32' => Checksum::CRC32,
            'NONE' => Checksum::NONE,
            default => throw new RuntimeException('不支持的源端 Binlog 校验算法'),
        };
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
