<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use EasySwoole\MysqlCdc\ReconnectAction;
use Generator;
use Throwable;

/** @internal 只在源端访问边界登记故障，不能把下游抛出的同类异常当成断线。 */
final class SubscriptionRetry
{
    private ?DisconnectEvent $failure = null;

    public function __construct(
        private readonly SubscriptionMonitor $monitor,
        private readonly TransportFailure $transport,
    ) {
    }

    /** @param iterable<Event> $events 正式复制流，起始模拟轮转和格式描述不重置失败次数。 */
    public function watch(iterable $events, bool $handoff = false, ?callable $progress = null): Generator
    {
        $phase = DisconnectPhase::INITIALIZE;
        try {
            foreach ($events as $event) {
                if ($phase === DisconnectPhase::SUBSCRIBE) {
                    $heartbeat = $event->type->isHeartbeat();
                    // 换源前缀和轮转文件头也占用物理字节，但不能放宽连续失败次数的重置条件。
                    if (!$heartbeat && $event->nextPosition > 0
                        && !($event->type === EventType::ROTATE && ($event->flags & 0x20))) {
                        $this->monitor->receivedPhysical(strlen($event->raw));
                    }
                    $physical = $event->nextPosition > 0 && $event->type !== EventType::FORMAT_DESCRIPTION
                        && !($handoff && $event->type === EventType::PREVIOUS_GTIDS);
                    if ($heartbeat || $physical) {
                        $this->monitor->received($heartbeat);
                        if ($progress !== null) {
                            $progress();
                        }
                    }
                } elseif ($event->type === EventType::FORMAT_DESCRIPTION) {
                    $phase = DisconnectPhase::SUBSCRIBE;
                    $this->monitor->subscribing();
                }
                yield $event;
                unset($event);
            }
        } catch (Throwable $error) {
            $this->failed($error, $phase);
        }
    }

    /** 保留对外抛出的异常对象。未识别的异常直接向上传播。 */
    public function failed(Throwable $error, DisconnectPhase $phase = DisconnectPhase::INITIALIZE): never
    {
        $phase = $this->transport->classify($error, $phase);
        if ($phase !== null) {
            $this->failure = new DisconnectEvent($error, $this->monitor->failedAttempt(), $phase);
        }
        throw $error;
    }

    public function decide(Throwable $error, callable $stopping, callable $onDisconnect): ?ReconnectAction
    {
        $event = $this->failure;
        $this->failure = null;
        if ($event === null || $event->getException() !== $error) {
            throw $error;
        }
        if ($stopping()) {
            return null;
        }
        $this->monitor->disconnected();
        $answer = $onDisconnect($event);
        if ($stopping()) {
            return null;
        }
        return match ($answer) {
            ReconnectAction::NEXT => ReconnectAction::NEXT,
            true, ReconnectAction::RETRY => ReconnectAction::RETRY,
            default => throw $error,
        };
    }
}
