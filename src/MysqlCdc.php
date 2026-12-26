<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use Closure;
use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\Data\NamedRow;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\Gtid\GtidIdentifier;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\TableFilter;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\Runtime\Bootstrap;
use EasySwoole\MysqlCdc\Runtime\Seek;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionRunner;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;

class MysqlCdc
{
    private ?Closure $onTransaction = null;
    private ?Closure $onMissingXa = null;
    private ?Closure $onDisconnect = null;
    private ?Closure $onSourceChanged = null;
    private bool $running = false;
    private ?SubscriptionRunner $subscription = null;

    public function __construct(protected Config $config)
    {
    }

    public function getConfig(): Config
    {
        return $this->config;
    }

    /** 只返回本实例的运行态，不连接 MySQL 或读取 SQLite。 */
    public function getState(): SubscriptionState
    {
        return $this->subscription?->state() ?? new SubscriptionState();
    }

    /** 只读 SQLite 最近提交的下一读取位置，不加载表结构和 GTID 集合。 */
    public function getCheckpointPosition(): ?BinlogPosition
    {
        return (new CheckpointStore($this->config->getSqlitePath()))->loadPosition();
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

    /** 在订阅锁内回收 SQLite 空闲页，不连接源端。 */
    public function vacuum(): void
    {
        $this->manage(static fn(CheckpointStore $store) => $store->vacuum());
    }

    /** 仅完成启动检查与快照采集，返回后不再占用订阅。 */
    public function initialize(StartupMode $mode = StartupMode::AUTO): Checkpoint
    {
        return $this->manage(static fn(CheckpointStore $store, Config $config) =>
            Bootstrap::initialize($config, $store, $mode)->snapshot->checkpoint);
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
            Seek::run($config, $store, $lock, $target, $onMissingXa));
    }

    /** 从已有断点向前跳到同一源的事务组头，目标组由下次订阅处理。 */
    public function seekToPosition(string $file, int $position, ?callable $onMissingXa = null): Checkpoint
    {
        BinlogPosition::checkOffset($file, $position);
        $target = new BinlogPosition($file, $position);
        return $this->manage(static fn(CheckpointStore $store, Config $config, SubscriptionLock $lock) =>
            Seek::run($config, $store, $lock, $target, $onMissingXa));
    }

    /** 管理操作与复制流使用同一把订阅锁。 */
    private function manage(callable $operation): mixed
    {
        $config = clone $this->config;
        [$store, $lock] = $this->acquire($config);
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
        foreach ($this->session($mode, clone $this->config) as [, $events]) {
            yield from $events;
        }
    }

    /**
     * 从同一断点的结构和日志开始，按事件发生时的列名逐行读取命中的表。
     * 行镜像可能来自最终回滚的 XA。业务消费请使用 subscribe()。
     * @return \Generator<int, NamedRow>
     */
    public function rows(StartupMode $mode = StartupMode::AUTO): \Generator
    {
        $config = clone $this->config;
        foreach ($this->session($mode, $config) as [$snapshot, $events]) {
            yield from (new SchemaDecoder($snapshot, $config->isCheckCascadingForeignKeys(),
                TableFilter::fromConfig($config)))->stream($events, TransactionLimits::fromConfig($config));
        }
    }

    /** @param callable(Transaction):mixed $callback 串行交付提交与回滚，忽略返回值。 */
    public function setOnTransaction(callable $callback): static
    {
        $this->onTransaction = Closure::fromCallable($callback);
        return $this;
    }

    /** @param null|callable(Transaction):bool $callback 仅授权本实例订阅，跳转需单独授权。 */
    public function setOnMissingXa(?callable $callback): static
    {
        $this->onMissingXa = $callback === null ? null : Closure::fromCallable($callback);
        return $this;
    }

    /** @param null|callable(DisconnectEvent):(bool|ReconnectAction) $callback 仅源端传输故障触发。 */
    public function setOnDisconnect(?callable $callback): static
    {
        $this->onDisconnect = $callback === null ? null : Closure::fromCallable($callback);
        return $this;
    }

    /** @param null|callable(SourceChangedEvent):void $callback 活动源或已确认源变化后同步通知。 */
    public function setOnSourceChanged(?callable $callback): static
    {
        $this->onSourceChanged = $callback === null ? null : Closure::fromCallable($callback);
        return $this;
    }

    /** 在首次可能让出协程前固定本次订阅的回调，重连期间不重新取值。 */
    public function subscribe(StartupMode $mode = StartupMode::AUTO): void
    {
        $callback = $this->onTransaction ?? throw new \LogicException('订阅前必须通过 setOnTransaction() 注册事务回调');
        $config = clone $this->config;
        $options = new SubscriptionOptions($callback, $this->onMissingXa, $this->onDisconnect, $this->onSourceChanged);
        $runner = new SubscriptionRunner($config, self::serverId($config), $options, $mode);
        [$store, $lock] = $this->acquire($config, $runner);
        try {
            $runner->run($store);
        } finally {
            $this->release($lock);
        }
    }

    /** 回调中请求停止会先确认当前事务。其他协程可在空闲或组装期间请求停止。 */
    public function stop(): void
    {
        $this->subscription?->stop();
    }

    private static function serverId(Config $config): int
    {
        $serverId = $config->getServerId();
        if ($serverId === null || $serverId < 1 || $serverId > 0xffffffff) {
            throw new \InvalidArgumentException('serverId 必须是 1 到 4294967295 之间的整数');
        }
        return $serverId;
    }

    /** 只读入口始终只打开一条流，迭代期间持锁。 */
    private function session(StartupMode $mode, Config $config): \Generator
    {
        $serverId = self::serverId($config);
        [$store, $lock] = $this->acquire($config);
        $connection = null;
        try {
            $start = Bootstrap::initialize($config, $store, $mode);
            $history = new BinlogHistory();
            $history->rememberFiles($start->files);
            $replica = clone $config;
            $replica->setDatabase('');
            $connection = new ReplicationConnection($replica);
            $snapshot = $start->snapshot;
            $events = $connection->events($snapshot->checkpoint, $serverId);
            yield [$snapshot, $history->track($snapshot->checkpoint, $events)];
        } finally {
            try {
                $connection?->close();
            } finally {
                $store->close();
                $this->release($lock);
            }
        }
    }

    /** @return array{CheckpointStore,SubscriptionLock} */
    private function acquire(Config $config, ?SubscriptionRunner $runner = null): array
    {
        if ($this->running) {
            throw new SubscriptionLockedException('当前实例已在使用中');
        }
        // 路径检查和打开锁都可能切换协程。先通过互斥检查，再登记本次停止入口。
        $this->running = true;
        $this->subscription = $runner;
        try {
            $store = new CheckpointStore($config->getSqlitePath());
            return [$store, new SubscriptionLock($store->path)];
        } catch (\Throwable $error) {
            $this->subscription = null;
            $this->running = false;
            throw $error;
        }
    }

    private function release(SubscriptionLock $lock): void
    {
        try {
            $lock->release();
        } finally {
            $this->subscription = null;
            $this->running = false;
        }
    }
}
