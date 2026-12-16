<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Data\NamedRow;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Exception\SubscriptionLockedException;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;
use EasySwoole\MysqlCdc\Storage\CheckpointStore;
use EasySwoole\MysqlCdc\Storage\SubscriptionLock;

class MysqlCdc
{
    private bool $running = false;
    private bool $stopRequested = false;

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

    /** 清除本地断点，下次 AUTO 从新的源端位点开始。 */
    public function clear(): void
    {
        $store = new CheckpointStore($this->config->getSqlitePath());
        $lock = $this->acquire($store);
        try {
            $store->clear();
        } finally {
            $this->release($lock);
        }
    }

    /** 仅完成启动检查与快照采集，返回后不再占用订阅。 */
    public function initialize(StartupMode $mode = StartupMode::AUTO): Checkpoint
    {
        $config = clone $this->config;
        $store = new CheckpointStore($config->getSqlitePath());
        $lock = $this->acquire($store);
        try {
            return Bootstrap::initialize($config, $store, $mode);
        } finally {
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
     * @return \Generator<int, NamedRow>
     */
    public function rows(StartupMode $mode = StartupMode::AUTO): \Generator
    {
        foreach ($this->session($mode) as [$checkpoint, $events]) {
            yield from (new SchemaDecoder($checkpoint))->decode($events);
        }
    }

    /**
     * 串行回调。正常返回即确认，异常直接传给调用方，未确认的事务在恢复时重读。
     * @param callable(Transaction):void $callback
     */
    public function subscribe(callable $callback, StartupMode $mode = StartupMode::AUTO): void
    {
        foreach ($this->session($mode) as [$checkpoint, $events, $store]) {
            $this->stopRequested = false;
            $file = $checkpoint->file;
            $position = $checkpoint->position;
            foreach ((new SchemaDecoder($checkpoint))->transactions($events) as $transaction) {
                if ($transaction->xaPhase === XaPhase::COMMIT) {
                    $transaction = $store->restoreXa($transaction);
                }
                // PREPARE 仅保存待决数据。回滚和外库事务没有需要交付的行。
                if ($transaction->xaPhase !== XaPhase::PREPARE && $transaction->getEvents()) {
                    $result = $callback($transaction);
                    if ($result instanceof \Generator) {
                        throw new \LogicException('订阅回调必须同步完成，不能返回生成器');
                    }
                    unset($result);
                }
                $store->advance($transaction, $file, $position, $checkpoint->lowerCaseTableNames);
                $file = $transaction->getBinlogFile();
                $position = $transaction->getEndPosition();
                unset($transaction);
                if ($this->stopRequested) {
                    return;
                }
            }
        }
    }

    /** 在回调中调用，当前事务确认成功后结束本次订阅。 */
    public function stop(): void
    {
        $this->stopRequested = true;
    }

    /** 在订阅锁内只打开一次会话，三种读取方式共享同一份起点和复制连接。 */
    private function session(StartupMode $mode): \Generator
    {
        $config = clone $this->config;
        $serverId = $config->getServerId();
        if ($serverId === null || $serverId < 1 || $serverId > 0xffffffff) {
            throw new \InvalidArgumentException('serverId 必须是 1 到 4294967295 之间的整数');
        }
        $store = new CheckpointStore($config->getSqlitePath());
        $lock = $this->acquire($store);
        try {
            $checkpoint = Bootstrap::initialize($config, $store, $mode);
            $config->setDatabase('');
            $events = (new ReplicationConnection($config))->events($checkpoint, $serverId);
            yield [$checkpoint, $events, $store];
        } finally {
            $this->release($lock);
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
        $lock->release();
        $this->running = false;
    }
}
