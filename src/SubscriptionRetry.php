<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Exception\TimeoutException;
use Generator;
use RuntimeException;
use Throwable;

/** @internal 只在源端访问边界登记故障，不能把下游抛出的同类异常当成断线。 */
final class SubscriptionRetry
{
    private int $attempts = 0;
    private ?DisconnectEvent $failure = null;

    public function __construct(private StartupMode $mode)
    {
    }

    public function mode(): StartupMode
    {
        return $this->mode;
    }

    public function checkpointSeen(): void
    {
        $this->mode = StartupMode::RESUME;
    }

    /** @param iterable<Event> $events 正式复制流，起始轮转和格式描述由前缀检查重放。 */
    public function watch(iterable $events): Generator
    {
        $phase = DisconnectPhase::INITIALIZE;
        try {
            foreach ($events as $event) {
                if ($phase === DisconnectPhase::SUBSCRIBE) {
                    if ($this->attempts && ($event->type->isHeartbeat() || $event->nextPosition > 0)) {
                        $this->attempts = 0;
                    }
                } elseif ($event->type === EventType::FORMAT_DESCRIPTION) {
                    $phase = DisconnectPhase::SUBSCRIBE;
                }
                yield $event;
            }
        } catch (Throwable $error) {
            $this->failed($error, $phase);
        }
    }

    /** 保留对外抛出的异常对象。未识别的异常直接向上传播。 */
    public function failed(Throwable $error, DisconnectPhase $phase = DisconnectPhase::INITIALIZE): never
    {
        $cause = $error instanceof BootstrapException ? $error->getPrevious() : $error;
        if ($cause !== null) {
            $phase = self::transportPhase($cause, $phase);
            if ($phase !== null) {
                $this->failure = new DisconnectEvent($error, ++$this->attempts, $phase);
            }
        }
        throw $error;
    }

    /** mysqli 的 PacketStream 在对端正常关闭时可能返回 errno 0，按其 I/O 操作区分。 */
    private static function transportPhase(Throwable $cause, DisconnectPhase $phase): ?DisconnectPhase
    {
        if ($cause instanceof ReplicationEndedException) {
            return $phase;
        }
        $type = $cause::class;
        if (($type === MySqlException::class || $type === RuntimeException::class)
            && in_array($cause->getCode(), [1053, 1158, 1159, 1160, 1161, 4031], true)) {
            return $phase;
        }
        if ($type !== MySqlException::class && !$cause instanceof TimeoutException) {
            return null;
        }
        if (preg_match('/^MySQL (connect|handshake|authentication(?: switch)?|full authentication|public key(?: request)?|TLS request) (?:failed:|timed out)/', $cause->getMessage())) {
            return DisconnectPhase::CONNECT;
        }
        if ($cause instanceof TimeoutException) {
            return str_starts_with($cause->getMessage(), 'MySQL TLS handshake ') ? DisconnectPhase::CONNECT : $phase;
        }
        return preg_match('/^MySQL (?:query|charset|column metadata|column terminator|result row|replication) failed:/', $cause->getMessage())
            ? $phase : null;
    }

    public function retry(Throwable $error, SubscriptionSession $session, callable $onDisconnect): bool
    {
        $event = $this->failure;
        $this->failure = null;
        if ($event === null || $event->getException() !== $error) {
            throw $error;
        }
        if ($session->isStopping()) {
            return false;
        }
        $answer = $onDisconnect($event);
        if ($session->isStopping()) {
            return false;
        }
        if ($answer !== true) {
            throw $error;
        }
        return true;
    }
}
