<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use Closure;
use EasySwoole\MysqlCdc\SourceChangedEvent;

/** @internal 一次显式订阅固定的回调。跳转只装配本次授权的缺失 XA 决策。 */
final class SubscriptionOptions
{
    public function __construct(
        public readonly ?Closure $onTransaction = null,
        public readonly ?Closure $onMissingXa = null,
        public readonly ?Closure $onDisconnect = null,
        private readonly ?Closure $onSourceChanged = null,
    ) {
    }

    public function notify(?SourceChangedEvent $event): void
    {
        if ($event !== null && $this->onSourceChanged !== null) {
            ($this->onSourceChanged)($event);
        }
    }
}
