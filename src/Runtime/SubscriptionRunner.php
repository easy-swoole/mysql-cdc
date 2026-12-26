<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\Gtid\GtidHandoff;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\Protocol\TransportFailure;
use EasySwoole\MysqlCdc\ReconnectAction;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\SubscriptionState;
use Throwable;

/** @internal 一次订阅持有同一把锁。每轮先关闭连接，再执行用户的重连决策。 */
final class SubscriptionRunner
{
    private readonly SubscriptionMonitor $monitor;
    private readonly TransportFailure $transport;
    private readonly SubscriptionRetry $retry;
    private readonly SubscriptionSources $sources;
    private SubscriptionSession $session;

    public function __construct(
        private readonly SubscriptionOptions $options,
        private readonly CheckpointStore $store,
        private StartupMode $mode,
    ) {
        $this->monitor = new SubscriptionMonitor();
        $this->transport = new TransportFailure($this->monitor->connecting(...));
        $this->sources = new SubscriptionSources();
        $this->retry = new SubscriptionRetry($this->monitor, $this->transport, $this->sources);
    }

    public function stop(): void
    {
        $this->session->stop();
    }

    public function state(): SubscriptionState
    {
        return $this->monitor->snapshot($this->session->isStopping(), $this->retry->attempts());
    }

    public function run(): void
    {
        while (true) {
            $this->session = SubscriptionSession::fromConfig($this->options->config, $this->monitor);
            try {
                try {
                    $this->attempt();
                } finally {
                    $this->store->close();
                }
                return;
            } catch (Throwable $error) {
                $action = $this->retry->decide($error, $this->session->isStopping(...), $this->options->onDisconnect);
                if ($action === null) {
                    return;
                }
                if ($action === ReconnectAction::NEXT) {
                    if (!$this->sources->next()) {
                        throw $error;
                    }
                } else {
                    $this->sources->retry();
                }
                $this->monitor->retrying();
                unset($error);
            }
        }
    }

    private function checkpointSeen(Checkpoint $checkpoint): void
    {
        // 看见或建立断点后，即使重连时文件丢失也不能退回首次 AUTO。
        $this->mode = StartupMode::RESUME;
        $this->monitor->restored($checkpoint);
    }

    private function select(Config $config): ?StreamStart
    {
        $snapshot = Bootstrap::load($config, $this->store, $this->mode);
        if ($snapshot) {
            $this->checkpointSeen($snapshot->checkpoint);
        }
        while (!$this->session->isStopping()) {
            $this->sources->select($config, $snapshot?->checkpoint);
            $this->monitor->attempting($this->sources->address());
            try {
                $start = Bootstrap::open($config, $this->store, $snapshot, allowSwitch: true, transport: $this->transport);
                if (!$snapshot) {
                    $this->checkpointSeen($start->snapshot->checkpoint);
                }
                return $start;
            } catch (CheckpointException $error) {
                if ($error->reason !== CheckpointError::GTID_MISSING) {
                    throw $error;
                }
                if ($this->session->isStopping()) {
                    return null;
                }
                if (!$this->sources->next(true)) {
                    throw $error;
                }
            }
        }
        return null;
    }

    private function attempt(): void
    {
        $config = clone $this->options->config;
        try {
            $start = $this->select($config);
        } catch (Throwable $error) {
            $this->retry->failed($error);
        }
        if ($start === null || $this->session->isStopping()) {
            return;
        }
        $history = $this->session->history;
        $history->rememberFiles($start->files);
        $config->setDatabase('');
        $stopping = $this->session->isStopping(...);
        $connection = new ReplicationConnection($config, transport: $this->transport, stopping: $stopping);
        try {
            $snapshot = $start->snapshot;
            $durable = $snapshot->checkpoint;
            $id = $this->options->serverId;
            $heartbeat = $config->subscriptionHeartbeat();
            $covered = $start->changesSource() ? $snapshot->gtidSet() : null;
            $stream = $covered === null
                ? $connection->events($durable, $id, $heartbeat)
                : $connection->dump($start->sourceUuid, '', 4, $id, $heartbeat, $covered);
            $events = $this->retry->watch($stream, handoff: $covered !== null);

            // valid() 停在首个响应，不跳过首事件。用户通知在 watch 的传输异常捕获范围外执行。
            if (!$events->valid() || $stopping()) {
                return;
            }
            $change = $this->monitor->streaming(SourceInfo::fromAddress($start->address, $start->sourceUuid));
            $notify = $this->options->onSourceChanged;
            if ($change !== null && $notify !== null) {
                $notify($change);
                if ($stopping()) {
                    return;
                }
            }

            $onFirstGroup = null;
            if ($covered !== null) {
                $handoff = GtidHandoff::open($start->sourceUuid, $covered, $events, $history, $stopping);
                if ($handoff === null) {
                    return;
                }
                [$position, $events] = $handoff;
                $this->retry->subscribed();
                $onFirstGroup = $this->retry->progress(...);
                $snapshot = $snapshot->withPosition($position, $start->address);
            }
            $this->session->subscribe($snapshot, $events, $this->store, $this->options->onTransaction,
                $this->options->onMissingXa, $start, $onFirstGroup, $notify);
        } finally {
            $connection->close();
        }
    }
}
