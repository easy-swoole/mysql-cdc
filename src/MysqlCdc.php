<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Protocol\ReplicationConnection;

class MysqlCdc
{
    public function __construct(protected Config $config)
    {
    }

    public function getConfig(): Config
    {
        return $this->config;
    }

    /** 首次建立订阅快照，后续启动校验并加载已保存的断点。 */
    public function initialize(): Checkpoint
    {
        return Bootstrap::initialize(clone $this->config);
    }

    /**
     * 读取实例级原始事件流。收到事件不表示下游已确认，因此这里不推进持久化位点。
     * @return \Generator<int, Event>
     */
    public function events(): \Generator
    {
        $config = clone $this->config;
        $serverId = $config->getServerId();
        if ($serverId === null || $serverId < 1 || $serverId > 0xffffffff) {
            throw new \InvalidArgumentException('serverId 必须是 1 到 4294967295 之间的整数');
        }
        $checkpoint = Bootstrap::initialize($config);
        yield from (new ReplicationConnection($config))->events($checkpoint, $serverId);
    }
}
