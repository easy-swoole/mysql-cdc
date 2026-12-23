<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Binlog\GtidSet;
use EasySwoole\MysqlCdc\Exception\CheckpointException;

/** @internal 单次订阅的候选列表。只选择地址，不建立或持有连接。 */
final class SubscriptionSources
{
    private array $addresses = [];
    private int $index = 0;
    private int $visited = 1;
    private bool $selecting = false;

    public function select(Config $config, ?Checkpoint $checkpoint): void
    {
        if (!$this->addresses) {
            $this->addresses[] = $config->address();
            foreach ($config->getStandby() as $node) {
                $address = ['host' => $node['host'], 'port' => $node['port']];
                if (!in_array($address, $this->addresses, true)) {
                    $this->addresses[] = $address;
                }
            }
            $this->index = array_search($checkpoint?->sourceAddress, $this->addresses, true) ?: 0;
        }
        $address = $this->addresses[$this->index];
        $config->setHost($address['host']);
        $config->setPort($address['port']);
    }

    public function next(bool $lagging = false): bool
    {
        if (($lagging && !$this->selecting) || $this->visited >= count($this->addresses)) {
            return false;
        }
        $this->selecting = true;
        ++$this->visited;
        $this->index = ($this->index + 1) % count($this->addresses);
        return true;
    }

    public function retry(): void
    {
        $this->selecting = false;
    }

    public function progress(): void
    {
        $this->visited = 1;
        $this->selecting = false;
    }

    /** 先判定必要日志是否已清理，再检查节点是否包含已确认历史。 */
    public static function verify(string $address, GtidSet $covered, GtidSet $executed, GtidSet $purged): void
    {
        $lost = $purged->subtract($covered);
        if (!$lost->isEmpty()) {
            throw new CheckpointException(CheckpointError::BINLOG_PURGED, "{$address} 已清理必要 GTID：{$lost}");
        }
        $missing = $covered->subtract($executed);
        if (!$missing->isEmpty()) {
            throw new CheckpointException(CheckpointError::GTID_MISSING, "{$address} 缺少已确认 GTID：{$missing}");
        }
    }
}
