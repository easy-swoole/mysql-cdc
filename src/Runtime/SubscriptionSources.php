<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Config;

/** @internal 每次操作独立选址。管理入口只初选一次，订阅在重试期间保留候选进度。 */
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
            foreach ($config->isGtidMode() ? $config->getStandby() : [] as $node) {
                $address = ['host' => $node['host'], 'port' => $node['port']];
                if (!in_array($address, $this->addresses, true)) {
                    $this->addresses[] = $address;
                }
            }
            $this->index = array_search($checkpoint?->sourceAddress, $this->addresses, true) ?: 0;
        }
        $address = $this->address();
        $config->setHost($address['host']);
        $config->setPort($address['port']);
    }

    /** @return array{host:string,port:int} 本次连接尝试的地址，可能与持久化断点不同。 */
    public function address(): array
    {
        return $this->addresses[$this->index];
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
}
