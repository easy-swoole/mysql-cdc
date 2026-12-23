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
use WeakMap;

/** @internal 只在源端访问边界登记故障，不能把下游抛出的同类异常当成断线。 */
final class SubscriptionRetry
{
    /** @var WeakMap<Throwable, bool> 并发工作连接按异常对象归因，不共享当前阶段标志。 */
    private WeakMap $connectFailures;
    private ?DisconnectEvent $failure = null;
    public readonly SubscriptionSources $sources;
    /** 仅当前尝试需要跨 UUID 自动定位时设置。 */
    public ?string $targetUuid = null;

    public function __construct(
        private StartupMode $mode, private readonly SubscriptionMonitor $monitor = new SubscriptionMonitor(),
    ) {
        $this->connectFailures = new WeakMap();
        $this->sources = new SubscriptionSources();
    }

    public static function connect(?self $retry, callable $connect, bool $worker = false): void
    {
        if ($retry === null) {
            $connect();
            return;
        }
        if (!$worker) {
            $retry->monitor->status = SubscriptionStatus::CONNECTING;
        }
        try {
            $connect();
        } catch (Throwable $error) {
            $retry->connectFailures[$error] = true;
            throw $error;
        } finally {
            if (!$worker) {
                $retry->monitor->status = SubscriptionStatus::INITIALIZING;
            }
        }
    }

    public function mode(): StartupMode
    {
        return $this->mode;
    }

    public function checkpointSeen(Checkpoint $checkpoint): void
    {
        $this->mode = StartupMode::RESUME;
        $this->monitor->durable = new BinlogPosition($checkpoint->file, $checkpoint->position,
            $checkpoint->gtidSet !== null ? $checkpoint->serverUuid : null);
    }

    /** @param iterable<Event> $events 正式复制流，起始模拟轮转和格式描述不重置失败次数。 */
    public function watch(iterable $events): Generator
    {
        $phase = DisconnectPhase::INITIALIZE;
        try {
            foreach ($events as $event) {
                if ($phase === DisconnectPhase::SUBSCRIBE) {
                    if ($event->type->isHeartbeat()) {
                        $this->monitor->heartbeatTime = time();
                        $this->monitor->attempts = 0;
                        $this->sources->progress();
                    } elseif ($event->nextPosition > 0 && $event->type !== EventType::FORMAT_DESCRIPTION
                        && !($this->targetUuid !== null && $event->type === EventType::PREVIOUS_GTIDS)) {
                        $this->sources->progress();
                        $this->monitor->eventTime = time();
                        $this->monitor->attempts = 0;
                    }
                } elseif ($event->type === EventType::FORMAT_DESCRIPTION) {
                    $phase = DisconnectPhase::SUBSCRIBE;
                    $this->monitor->status = SubscriptionStatus::SUBSCRIBING;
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
            if (isset($this->connectFailures[$cause])) {
                $phase = DisconnectPhase::CONNECT;
            }
            $phase = self::transportPhase($cause, $phase);
            if ($phase !== null) {
                $this->failure = new DisconnectEvent($error, ++$this->monitor->attempts, $phase);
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
        if ($type === MySqlException::class || $type === RuntimeException::class) {
            // 建连容量不足、主动取消查询与会话终止分别处理。
            // 有阶段限制的服务端错误不能再按驱动的通用 I/O 文案匹配。
            $code = $cause->getCode();
            if ($code === 1040) {
                return $phase === DisconnectPhase::CONNECT ? $phase : null;
            }
            if ($code === 1317) {
                return $phase === DisconnectPhase::SUBSCRIBE ? $phase : null;
            }
            if (in_array($code, [1053, 1158, 1159, 1160, 1161, 3169, 4031], true)) {
                return $phase;
            }
        }
        if ($cause instanceof TimeoutException) {
            return $phase;
        }
        if ($type !== MySqlException::class) {
            return null;
        }
        // 仅用驱动的 I/O 前缀识别通用异常，阶段由实际调用边界确定。
        return preg_match('/^MySQL (?:connect|handshake|authentication(?: switch)?|full authentication|public key(?: request)?|TLS request|query|charset|column metadata|column terminator|result row|replication) failed:/', $cause->getMessage())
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
        $this->monitor->disconnected();
        $answer = $onDisconnect($event);
        if ($session->isStopping()) {
            return false;
        }
        if ($answer === ReconnectAction::NEXT) {
            if (!$this->sources->next()) {
                throw $error;
            }
        } elseif ($answer === true || $answer === ReconnectAction::RETRY) {
            $this->sources->retry();
        } else {
            throw $error;
        }
        ++$this->monitor->reconnects;
        $this->monitor->status = SubscriptionStatus::INITIALIZING;
        return true;
    }
}
