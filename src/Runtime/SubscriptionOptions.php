<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use Closure;
use EasySwoole\MysqlCdc\Config;

/** @internal 一次显式 subscribe 的配置和回调。候选只修改单次连接的配置副本。 */
final class SubscriptionOptions
{
    public function __construct(
        public readonly Config $config,
        public readonly int $serverId,
        public readonly Closure $onTransaction,
        public readonly ?Closure $onMissingXa,
        public readonly ?Closure $onDisconnect,
        public readonly ?Closure $onSourceChanged,
    ) {
    }
}
