<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\StartupSnapshot;

/** @internal 一次源端检查的结果。换源首次提交前，快照仍表示原节点已确认的状态。 */
final class StreamStart
{
    public function __construct(
        public readonly StartupSnapshot $snapshot,
        public readonly string $sourceUuid,
        public readonly array $address,
        public readonly array $files = [],
    ) {
    }

    public function changesSource(): bool
    {
        return $this->sourceUuid !== $this->snapshot->checkpoint->serverUuid;
    }
}
