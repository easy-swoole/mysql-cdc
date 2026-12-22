<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Data\NamedRow;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;

class MysqlCdc
{
    private bool $running = false;
    private ?SubscriptionSession $subscription = null;

    public function __construct(protected Config $config)
    {
    }

    public function getConfig(): Config
    {
        return $this->config;
    }

    /** 只读本地已提交的断点，不连接源端，也不创建订阅。 */
    public function getCheckpoint(): ?Checkpoint
    {
        return (new CheckpointStore($this->config->getSqlitePath()))->load();
    }

    /**
     * 只读本地待决 XA 摘要，按准备顺序返回。prepared_at 是源端准备事件的 Unix 秒。
     * @return list<array{xid:string,prepare_gtid:?string,binlog_file:string,binlog_position:int,version:int,prepared_at:int,event_count:int,payload_bytes:int}>
     */
    public function getPendingXaTransactions(): array
    {
        return (new CheckpointStore($this->config->getSqlitePath()))->pendingXa();
    }

    /** 仅放弃指定 XID 的本地准备记录，不操作源端。 */
    public function forgetPendingXa(string $xid): void
    {
        $this->manage(static fn(CheckpointStore $store) => $store->forgetPendingXa($xid));
    }

    /** 调用者须确认当前表结构适用于旧断点。 */
    public function syncSchema(): Checkpoint
    {
        return $this->manage(static fn(CheckpointStore $store, Config $config) => Bootstrap::syncSchema($config, $store));
    }

    /** 清除本地断点和全部待决 XA，下次 AUTO 从新的源端位点开始。 */
    public function clear(): void
    {
        $this->manage(static fn(CheckpointStore $store) => $store->clear());
    }

    /** 仅完成启动检查与快照采集，返回后不再占用订阅。 */
    public function initialize(StartupMode $mode = StartupMode::AUTO): Checkpoint
    {
        return $this->manage(static fn(CheckpointStore $store, Config $config) =>
            Bootstrap::initialize($config, $store, $mode)->checkpoint);
    }

    /** 重新采集起点，成功后放弃原有积压和全部本地待决 XA。 */
    public function reset(?string $afterGtid = null): Checkpoint
    {
        $target = $afterGtid === null ? null : GtidIdentifier::parse($afterGtid);
        return $this->manage(static fn(CheckpointStore $store, Config $config) => Bootstrap::reset($config, $store, $target));
    }

    /**
     * 跳过目标组之前的积压，保留沿途结构演进与待决分支。
     * @param null|callable(Transaction):bool $onMissingXa 只有返回 true 才放弃缺失的独立结束段。
     */
    public function seekToGtid(string $gtid, ?callable $onMissingXa = null): Checkpoint
    {
        $target = GtidIdentifier::parse($gtid);
        return $this->manage(static fn(CheckpointStore $store, Config $config, SubscriptionLock $lock) =>
            GtidSeek::run($config, $store, $lock, $target, $onMissingXa));
    }

    /** 管理操作与复制流使用同一把订阅锁。 */
    private function manage(callable $operation): mixed
    {
        $config = clone $this->config;
        $store = new CheckpointStore($config->getSqlitePath());
        $lock = $this->acquire($store);
        try {
            return $operation($store, $config, $lock);
        } finally {
            $store->close();
            $this->release($lock);
        }
    }

    /**
     * 开始迭代时取得独占锁，直到生成器结束或被释放。原始事件不推进断点。
     * @return \Generator<int, Event>
     */
    public function events(StartupMode $mode = StartupMode::AUTO): \Generator
    {
        foreach ($this->session($mode) as [, $events]) {
            yield from $events;
        }
    }

    /**
     * 从同一断点的结构和日志开始，按事件发生时的列名逐行读取订阅库。
     * 行镜像可能来自最终回滚的 XA。业务消费请使用 subscribe()。
     * @return \Generator<int, NamedRow>
     */
    public function rows(StartupMode $mode = StartupMode::AUTO): \Generator
    {
        foreach ($this->session($mode) as [$snapshot, $events]) {
            yield from (new SchemaDecoder($snapshot, $this->config->isCheckCascadingForeignKeys()))->decode($events);
        }
    }

    /**
     * 有订阅事件的提交与回滚均串行回调。同步回调的返回值被忽略，正常返回后按配置合并确认。异常向外传播。
     * @param callable(Transaction):mixed $callback
     * @param null|callable(Transaction):bool $onMissingXa 只有返回 true 才放弃缺失的独立结束段。
     */
    public function subscribe(
        callable $callback, StartupMode $mode = StartupMode::AUTO, ?callable $onMissingXa = null,
    ): void {
        $subscription = new SubscriptionSession(
            $this->config->isAllowPartialRowImages(), $this->config->isCheckCascadingForeignKeys(),
            $this->config->getCheckpointBatchSize(), $this->config->getCheckpointInterval(),
        );
        foreach ($this->session($mode, $subscription) as [$snapshot, $events, $store]) {
            $subscription->run($snapshot, $events, $store, $callback, $onMissingXa);
        }
    }

    /** 回调中请求停止会先确认当前事务。其他协程可在空闲或组装期间请求停止。 */
    public function stop(): void
    {
        $this->subscription?->stop();
    }

    /** 在订阅锁内只打开一次会话，三种读取方式共享同一份起点和复制连接。 */
    private function session(StartupMode $mode, ?SubscriptionSession $subscription = null): \Generator
    {
        $config = clone $this->config;
        $serverId = $config->getServerId();
        if ($serverId === null || $serverId < 1 || $serverId > 0xffffffff) {
            throw new \InvalidArgumentException('serverId 必须是 1 到 4294967295 之间的整数');
        }
        $store = new CheckpointStore($config->getSqlitePath());
        $lock = $this->acquire($store);
        $this->subscription = $subscription;
        $connection = null;
        try {
            $history = $subscription?->history ?? new BinlogHistory();
            $replica = clone $config;
            $replica->setDatabase('');
            $connection = new ReplicationConnection($replica);
            // 订阅依靠心跳检查停止请求和待确认事务的刷新期限，原始流沿用原心跳周期。
            $heartbeat = $subscription === null ? 30.0 : 1.0;
            $events = null;
            $openStream = static function (string $uuid, string $file, int $position) use (
                $connection, $serverId, $heartbeat, &$events,
            ): string {
                [$digest, $events] = $connection->open($uuid, $file, $position, $serverId, $heartbeat);
                return $digest;
            };
            $snapshot = Bootstrap::initialize($config, $store, $mode, $history, $openStream);
            $events ??= $connection->events($snapshot->checkpoint, $serverId, $heartbeat);
            // 订阅在 run 内跟踪同一条流并冻结确认摘要。只读入口也须验证实时位置。
            if ($subscription === null) {
                $events = $history->track($snapshot->checkpoint, $events);
            }
            yield [$snapshot, $events, $store];
        } finally {
            $this->subscription = null;
            try {
                $connection?->close();
            } finally {
                $store->close();
                $this->release($lock);
            }
        }
    }

    private function acquire(CheckpointStore $store): SubscriptionLock
    {
        if ($this->running) {
            throw new SubscriptionLockedException('当前实例已在使用中');
        }
        // 打开锁文件时可能切换协程，须先占用当前实例。
        $this->running = true;
        try {
            return new SubscriptionLock($store->path);
        } catch (\Throwable $error) {
            $this->running = false;
            throw $error;
        }
    }

    private function release(SubscriptionLock $lock): void
    {
        try {
            $lock->release();
        } finally {
            $this->running = false;
        }
    }
}
