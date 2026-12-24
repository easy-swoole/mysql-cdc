<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Gtid\GtidSet;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;

/** @internal 起点的结构和集合只构建一次，工作副本按写时复制隔离。 */
final class StartupSnapshot
{
    private function __construct(
        public readonly Checkpoint $checkpoint,
        private readonly SchemaRepository $repository,
        private readonly ?GtidSet $covered,
    ) {
    }

    public static function from(Checkpoint|self $source): self
    {
        if ($source instanceof self) {
            return $source;
        }
        return new self($source, SchemaRepository::fromCheckpoint($source),
            $source->gtidSet === null ? null : GtidSet::parse($source->gtidSet));
    }

    /** 换源只改变物理起点，不能用候选节点的当前表结构解释历史行。 */
    public function withPosition(BinlogPosition $position, array $address): self
    {
        $old = $this->checkpoint;
        $start = new Checkpoint($position->serverUuid, $old->database, $position->file, $position->position,
            $old->tables, $old->schemaMetadata, $old->lowerCaseTableNames, $old->createdAt, $old->updatedAt,
            $old->eventTimestamp, $old->lastGtid, $old->gtidSet, $address);
        return new self($start, $this->repository, $this->covered);
    }

    public function gtidSet(): ?GtidSet
    {
        return $this->covered === null ? null : clone $this->covered;
    }

    public function repository(): SchemaRepository
    {
        return clone $this->repository;
    }
}
