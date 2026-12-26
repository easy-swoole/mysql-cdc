<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

/** 同一类型下相邻两次来源的 UUID 发生变化。 */
final class SourceChangedEvent
{
    public function __construct(
        private readonly SourceChangeType $type,
        private readonly SourceInfo $previous,
        private readonly SourceInfo $current,
    ) {
    }

    public function getType(): SourceChangeType
    {
        return $this->type;
    }

    public function getPrevious(): SourceInfo
    {
        return $this->previous;
    }

    public function getCurrent(): SourceInfo
    {
        return $this->current;
    }
}
