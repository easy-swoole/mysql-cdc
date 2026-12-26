<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\Event as BinlogEvent;
use EasySwoole\MysqlCdc\Exception\TransactionLimitException;

/** @internal 实时组装和恢复待决 XA 使用相同阈值。 */
final class TransactionLimits
{
    private function __construct(
        private readonly int $events,
        private readonly int $bytes,
        private readonly int $innerBytes,
        private readonly int $uncompressedBytes,
    ) {
    }

    public static function fromConfig(Config $config): ?self
    {
        $events = $config->getMaxTransactionEvents();
        $bytes = $config->getMaxTransactionBytes();
        $innerBytes = $config->getMaxInnerEventBytes();
        $uncompressedBytes = $config->getMaxUncompressedTransactionBytes();
        return $events || $bytes || $innerBytes || $uncompressedBytes
            ? new self($events, $bytes, $innerBytes, $uncompressedBytes) : null;
    }

    public function checkInnerEvent(string $file, BinlogEvent $head, int $size): void
    {
        $this->checkPayload($file, $head, 'maxInnerEventBytes', $this->innerBytes, $size);
    }

    public function checkUncompressed(string $file, BinlogEvent $head, int $size): void
    {
        $this->checkPayload($file, $head, 'maxUncompressedTransactionBytes', $this->uncompressedBytes, $size);
    }

    private function checkPayload(string $file, BinlogEvent $head, string $name, int $limit, int $size): void
    {
        if ($limit && $size > $limit) {
            $gtid = $head->type->isNamedGtid() ? $head->data->identifier() : null;
            throw new TransactionLimitException($file, $head->startPosition(), $gtid, $name, $limit, $size);
        }
    }

    public function checkBytes(
        string $file, int $start, ?string $gtid, int $end, bool $declared = false,
    ): void {
        if ($this->bytes && $end - $start > $this->bytes) {
            throw new TransactionLimitException($file, $start, $gtid, 'maxTransactionBytes', $this->bytes, $end - $start, $declared);
        }
    }

    public function checkEvents(string $file, int $start, ?string $gtid, int $count): void
    {
        if ($this->events && $count > $this->events) {
            throw new TransactionLimitException($file, $start, $gtid, 'maxTransactionEvents', $this->events, $count);
        }
    }
}
