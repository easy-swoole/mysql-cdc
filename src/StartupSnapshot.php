<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Schema\SchemaRepository;

/** @internal 一个起点和按该位点构建的结构。只在本次启动内复用。 */
final class StartupSnapshot
{
    private readonly SchemaRepository $repository;

    public function __construct(public readonly Checkpoint $checkpoint)
    {
        $this->repository = SchemaRepository::fromCheckpoint($checkpoint);
    }

    public static function from(Checkpoint|self $source): self
    {
        return $source instanceof self ? $source : new self($source);
    }

    public function repository(): SchemaRepository
    {
        // 库表映射按写时复制隔离，表和列本身不可变。
        return clone $this->repository;
    }
}
