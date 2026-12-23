<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** @internal 一次提交的完整进度。位置携带真实源 UUID，集合只在冻结时序列化。 */
final class CheckpointProgress
{
    public function __construct(
        public readonly BinlogPosition $position,
        public readonly ?int $timestamp = null,
        public readonly ?string $lastGtid = null,
        public readonly ?string $gtidSet = null,
        public readonly ?array $sourceAddress = null,
    ) {
    }

    public static function fromTransaction(Transaction $tx): self
    {
        return new self(new BinlogPosition($tx->getBinlogFile(), $tx->getEndPosition(), $tx->getServerUuid()),
            $tx->getTimestamp(), $tx->getGtid());
    }

    public static function from(Checkpoint $checkpoint): self
    {
        return new self(BinlogPosition::from($checkpoint), $checkpoint->eventTimestamp, $checkpoint->lastGtid,
            $checkpoint->gtidSet, $checkpoint->sourceAddress);
    }
}
