<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 复制使用的配置地址和对应的 MySQL 节点身份。 */
final class SourceInfo
{
    public function __construct(
        public readonly string $host,
        public readonly int $port,
        public readonly string $serverUuid,
    ) {
    }

    /**
     * @internal
     * @param array{host:string,port:int} $address
     */
    public static function fromAddress(array $address, string $serverUuid): self
    {
        return new self($address['host'], $address['port'], $serverUuid);
    }
}
