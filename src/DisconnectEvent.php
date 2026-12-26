<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use Throwable;

/** 同一次订阅中，源端传输中断后的重连决策。 */
final class DisconnectEvent
{
    /** @param array{host:string,port:int} $address */
    public function __construct(
        private readonly Throwable $exception,
        private readonly int $attempts,
        private readonly DisconnectPhase $phase,
        private readonly array $address,
    ) {
    }

    public function getException(): Throwable
    {
        return $this->exception;
    }

    /** 从 1 开始，恢复实际读取后重新计数。 */
    public function getAttempts(): int
    {
        return $this->attempts;
    }

    public function getPhase(): DisconnectPhase
    {
        return $this->phase;
    }

    /** @return array{host:string,port:int} 故障发生时尝试连接的配置地址。 */
    public function getAddress(): array
    {
        return $this->address;
    }
}
