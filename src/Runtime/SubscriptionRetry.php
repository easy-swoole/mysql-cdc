<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use EasySwoole\MysqlCdc\ReconnectAction;
use EasySwoole\MysqlCdc\SourceInfo;
use Generator;
use Throwable;

/** @internal 只在源端访问边界登记故障，不能把下游抛出的同类异常当成断线。 */
final class SubscriptionRetry
{
    private DisconnectPhase $phase;
    private int $attempts = 0;
    private ?DisconnectEvent $failure = null;

    public function __construct(
        private readonly SubscriptionMonitor $monitor,
        private readonly TransportFailure $transport,
        private readonly SubscriptionSources $sources,
    ) {
    }

    /** 同源在起始文件头就绪，换源必须等 GtidHandoff 交回连续流。 */
    public function subscribed(): void
    {
        $this->phase = DisconnectPhase::SUBSCRIBE;
        $this->monitor->subscribing();
    }

    public function attempts(): int
    {
        return $this->attempts;
    }

    public function progress(): void
    {
        $this->attempts = 0;
        $this->sources->progress();
    }

    /** @param iterable<Event> $events 仅在真实输入上计量，交还换源首组时不重复计数。 */
    public function watch(iterable $events, SourceInfo $source, bool $handoff = false): Generator
    {
        $this->phase = DisconnectPhase::INITIALIZE;
        $started = false;
        $awaitProgress = !$handoff;
        try {
            foreach ($events as $event) {
                // 首个复制响应已经过身份和协议检查。换源等待新 GTID 时也能观察到活动源。
                if ($source !== null) {
                    $this->monitor->streaming($source);
                    $source = null;
                }
                $type = $event->type;
                if (!$started && $type === EventType::FORMAT_DESCRIPTION) {
                    $started = true;
                    if (!$handoff) {
                        $this->subscribed();
                    }
                } else {
                    $physical = $started && $event->hasPhysicalPosition();
                    $heartbeat = !$physical && $type->isHeartbeat();
                    if ($physical) {
                        $this->monitor->receivedPhysical(strlen($event->raw));
                    } elseif ($heartbeat) {
                        $this->monitor->receivedHeartbeat();
                    }
                    // 同源首次活动即可恢复。换源进展由首个处理完成的组报告。
                    if ($started && $awaitProgress && ($heartbeat || $physical)) {
                        $this->progress();
                        $awaitProgress = false;
                    }
                }
                yield $event;
                unset($event);
            }
        } catch (Throwable $error) {
            $this->failed($error, $this->phase);
        }
    }

    /** 保留对外抛出的异常对象。未识别的异常直接向上传播。 */
    public function failed(Throwable $error, DisconnectPhase $phase = DisconnectPhase::INITIALIZE): never
    {
        $phase = $this->transport->classify($error, $phase);
        if ($phase !== null) {
            $this->failure = new DisconnectEvent($error, ++$this->attempts, $phase, $this->sources->address());
        }
        throw $error;
    }

    public function decide(Throwable $error, callable $stopping, ?callable $onDisconnect): ?ReconnectAction
    {
        $event = $this->failure;
        $this->failure = null;
        if ($event === null || $event->getException() !== $error) {
            throw $error;
        }
        if ($stopping()) {
            return null;
        }
        if ($onDisconnect === null) {
            throw $error;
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
