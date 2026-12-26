<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog;

use EasySwoole\MysqlCdc\AbstractInterface\EventDataInterface;

/** 单个 v4 事件。raw 保留线上的完整事件，data 为已支持的事件体。 */
final class Event
{
    public const HEADER_LENGTH = 19;

    public function __construct(
        public readonly string $raw,
        public readonly int $timestamp,
        public readonly EventType $type,
        public readonly int $typeCode,
        public readonly int $serverId,
        public readonly int $nextPosition,
        public readonly int $flags,
        public readonly Checksum $checksum,
        public readonly ?EventDataInterface $data,
        /** 内部事件沿用外层物理跨度。普通事件的两个字段均为空。 */
        private readonly ?int $payloadStart = null,
        public readonly ?bool $payloadLast = null,
    ) {
    }

    /** 心跳、模拟轮转和载荷内层事件没有独立物理位置。起始文件头另由消费流识别。 */
    public function hasPhysicalPosition(): bool
    {
        return $this->nextPosition > 0 && $this->payloadLast === null && !$this->type->isHeartbeat()
            && !($this->type === EventType::ROTATE && ($this->flags & 0x20));
    }

    /** 仅用于文件中的物理事件，心跳和模拟轮转不占文件位置。 */
    public function startPosition(): int
    {
        return $this->payloadStart ?? ($this->nextPosition - strlen($this->raw));
    }
}
