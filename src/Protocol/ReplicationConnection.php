<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Protocol;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\Binlog\Gtid\PreviousGtids;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\MysqlCdc\ServerVersion;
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
        private readonly ?TransportFailure $transport = null,
        private readonly ?\Closure $stopping = null,
    ) {
        $this->stream = new PacketStream();
    }

    public function close(): void
    {
        $this->stream->close();
    }

    /** @return \Generator<int, Event> */
    public function events(Checkpoint $checkpoint, int $serverId, float $maxHeartbeat = 30.0): \Generator
    {
        return $this->dump($checkpoint->serverUuid, $checkpoint->file, $checkpoint->position, $serverId, $maxHeartbeat);
    }

    /** 使用空文件名和位置 4，让目标节点按集合选择起点。 */
    public static function gtidCommand(GtidSet $set, int $serverId): string
    {
        $data = PreviousGtids::encode($set);
        return "\x1e" . pack('vVVPV', 4, $serverId, 0, 4, strlen($data)) . $data;
    }

    /** 下一读取位置直接写入请求。临时扫描使用非阻塞模式，不占用常驻订阅的 serverId。 */
    public static function dumpCommand(string $file, int $start, int $serverId): string
    {
        BinlogPosition::checkOffset($file, $start);
        return "\x12" . pack('VvV', $start, (int) ($serverId === 0), $serverId) . $file;
    }

    /** @return \Generator<int, Event> */
    public function dump(
        string $uuid, string $file, int $start, int $serverId, float $maxHeartbeat, ?GtidSet $set = null,
    ): \Generator {
        $timeout = $this->config->getTimeout();
        try {
            TransportFailure::connect($this->transport, $this->connect(...));
            [$checksum, $version] = $this->verifySource($uuid);
            $prefix = ServerVersion::usesSourceTerminology($version) ? 'source' : 'master';
            // 心跳周期使用纳秒，读取超时按每个完整报文分别计算。
            $heartbeat = (int) (min($timeout / 2, $maxHeartbeat) * 1_000_000_000);
            $sql = "SET @{$prefix}_binlog_checksum = '{$checksum->name}', @{$prefix}_heartbeat_period = {$heartbeat}";
            $this->send("\x03" . $sql);
            $ok = $this->read();
            if (($ok[0] ?? '') !== "\0") {
                throw new RuntimeException('复制会话初始化失败');
            }
            ResultDecoder::parseOk($ok);
            $decoder = new EventDecoder($checksum);

            // 握手及身份查询可能让出协程。停止后不再发起复制请求。
            if ($this->stopping !== null && ($this->stopping)()) {
                return;
            }
            $this->send($set === null
                ? self::dumpCommand($file, $start, $serverId)
                : self::gtidCommand($set, $serverId));
            $expected = EventType::ROTATE;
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
                $event = $decoder->decode(substr($packet, 1), $this->mode);
                unset($packet);
                if ($expected !== null && !$event->type->isHeartbeat()) {
                    if ($event->type !== $expected || ($expected === EventType::ROTATE
                        && ($event->nextPosition !== 0 || ($set === null && $event->data->file !== $file)
                            || $event->data->file === '' || $event->data->position !== $start))) {
                        throw BinlogHistory::mismatch($file, $start);
                    }
                    $expected = $expected === EventType::ROTATE ? EventType::FORMAT_DESCRIPTION : null;
                }
                yield $event;
                unset($event);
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

    /** @return array{Checksum,string} 复制连接独立核对 UUID 和版本，设置与解码器一致的校验算法。 */
    private function verifySource(string $uuid): array
    {
        $this->send("\x03SELECT @@server_uuid AS uuid, @@GLOBAL.binlog_checksum AS checksum, VERSION() AS version");
        if ($this->read() !== "\x03") {
            throw new RuntimeException('复制连接未返回源库标识');
        }
        $columns = [];
        for ($i = 0; $i < 3; ++$i) {
            $columns[] = ResultDecoder::parseColumn($this->read());
        }
        $this->expectEof();
        $row = ResultDecoder::parseTextRow($this->read(), $columns);
        $this->expectEof();
        if ($row['uuid'] !== $uuid) {
            throw new RuntimeException("复制连接 {$this->config->getHost()}:{$this->config->getPort()} 身份不一致，"
                . "预期 UUID {$uuid}，实际 UUID {$row['uuid']}");
        }
        $checksum = match ($row['checksum']) {
            'CRC32' => Checksum::CRC32,
            'NONE' => Checksum::NONE,
            default => throw new RuntimeException('不支持的源端 Binlog 校验算法'),
        };
        return [$checksum, $row['version']];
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
            // 1236 也可指损坏或包过大，只有源端明确指出缺失文件或已清理的 GTID 才归类为日志清理。
            if ($code === 1236 && (str_contains($message, 'Could not find first log file name')
                || str_contains($message, 'has purged binary logs containing GTIDs'))) {
                throw new CheckpointException(CheckpointError::BINLOG_PURGED, "{$context}: {$message}");
            }
            throw new RuntimeException("{$context}: {$message}", $code);
        }
    }
}
