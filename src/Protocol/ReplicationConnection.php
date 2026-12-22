<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Protocol;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\MysqlCdc\SubscriptionRetry;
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

    public function __construct(
        private readonly Config $config,
        public DecodeMode $mode = DecodeMode::FULL,
        private readonly ?SubscriptionRetry $retry = null,
    ) {
        $this->stream = new PacketStream();
    }

    public function close(): void
    {
        $this->stream->close();
    }

    /** 非阻塞的临时复制连接只用于初始化，不占用常驻消费者的 server_id。 */
    public function inspect(string $uuid, string $file, int $start, int $end): string
    {
        $events = $this->dump($uuid, $file, $start, 0, 1.0, DecodeMode::SCHEMA);
        return BinlogHistory::prefix($events, $file, $start, $end, $this->config->getTimeout())[0];
    }

    /** @return \Generator<int, Event> */
    public function events(Checkpoint $checkpoint, int $serverId, float $maxHeartbeat = 30.0): \Generator
    {
        [$digest, $events] = $this->open($checkpoint->serverUuid, $checkpoint->file, $checkpoint->position,
            $serverId, $maxHeartbeat);
        if ($digest !== $checkpoint->historyDigest) {
            throw BinlogHistory::mismatch($checkpoint->file, $checkpoint->position);
        }
        yield from $events;
    }

    /**
     * 扫描到起点即返回摘要，续读流在调用方保存或核对断点后才开始交付。
     * @return array{string, \Generator<int, Event>}
     */
    public function open(string $uuid, string $file, int $position, int $serverId, float $maxHeartbeat): array
    {
        $events = $this->dump($uuid, $file, $position, $serverId, $maxHeartbeat);
        [$digest, $rotate, $format] = BinlogHistory::prefix(
            $events, $file, $position, $position, $this->config->getTimeout()
        );
        return [$digest, self::continuation($events, $rotate, $format, $serverId === 0)];
    }

    private static function continuation(\Generator $events, Event $rotate, Event $format, bool $finite): \Generator
    {
        yield $rotate;
        yield $format;
        while (true) {
            $events->next();
            if (!$events->valid()) {
                if ($finite) {
                    return;
                }
                throw new ReplicationEndedException('Binlog 流提前结束');
            }
            yield $events->current();
        }
    }

    private function dump(
        string $uuid, string $file, int $start, int $serverId, float $maxHeartbeat, ?DecodeMode $mode = null,
    ): \Generator {
        $timeout = $this->config->getTimeout();
        try {
            SubscriptionRetry::connect($this->retry, $this->connect(...));
            // 心跳周期使用纳秒，读取超时按每个完整报文分别计算。
            $heartbeat = (int) (min($timeout / 2, $maxHeartbeat) * 1_000_000_000);
            $sql = "SET @master_binlog_checksum = @@global.binlog_checksum, @master_heartbeat_period = {$heartbeat}";
            $this->send("\x03" . $sql);
            $ok = $this->read();
            if (($ok[0] ?? '') !== "\0") {
                throw new RuntimeException('复制会话初始化失败');
            }
            ResultDecoder::parseOk($ok);
            $decoder = new EventDecoder($this->verifySource($uuid));

            // 从文件头按事件边界校验历史。历史行仅验证事件头和校验码，不解码字段。
            $this->send("\x12" . pack('VvV', 4, (int) ($serverId === 0), $serverId) . $file);
            $position = 4;
            while (true) {
                $packet = $this->read();
                if (($packet[0] ?? '') === "\xfe" && (strlen($packet) === 5 || strlen($packet) === 1)) {
                    // 有限扫描以 EOF 正常收尾。源端关机时也可能主动结束常驻复制流。
                    if ($serverId === 0) {
                        return;
                    }
                    throw new ReplicationEndedException('源端提前结束 Binlog 复制流');
                }
                if (($packet[0] ?? '') !== "\0") {
                    throw new RuntimeException('Binlog 流收到未知响应');
                }
                $event = $decoder->decode(substr($packet, 1),
                    $position < $start ? DecodeMode::HEADER : ($mode ?? $this->mode));
                if (!$event->type->isHeartbeat()) {
                    $position = max($position, $event->nextPosition);
                }
                yield $event;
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
