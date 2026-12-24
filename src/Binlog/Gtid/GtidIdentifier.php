<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Gtid;

use EasySwoole\MysqlCdc\Binlog\Data\Gtid;
use InvalidArgumentException;

/** @internal 定位入口只解析一次单个 GTID。 */
final class GtidIdentifier
{
    private function __construct(
        public readonly string $uuid,
        public readonly ?string $tag,
        public readonly int $sequence,
    ) {
    }

    /** 组头解码已校验编号并规范化 UUID 和标签。 */
    public static function fromGtid(Gtid $gtid): self
    {
        return new self($gtid->sid, $gtid->tag, $gtid->gno);
    }

    public static function parse(string $value): self
    {
        $pattern = '/^([0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}):(?:([a-z_][a-z_0-9]{0,31}):)?([1-9][0-9]{0,18})$/D';
        if (!preg_match($pattern, strtolower($value), $parts) || (int) $parts[3] >= PHP_INT_MAX) {
            throw new InvalidArgumentException('需要单个有效 GTID，格式为 uuid[:tag]:gno');
        }
        return new self($parts[1], $parts[2] === '' ? null : $parts[2], (int) $parts[3]);
    }

    public function source(): string
    {
        return $this->uuid . ($this->tag === null ? '' : ':' . $this->tag);
    }

    public function matches(Gtid $event): bool
    {
        return $this->uuid === $event->sid && $this->tag === $event->tag && $this->sequence === $event->gno;
    }

    public function __toString(): string
    {
        return $this->uuid . ':' . ($this->tag === null ? '' : $this->tag . ':') . $this->sequence;
    }
}
