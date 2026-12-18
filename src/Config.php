<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\Mysqli\Config as MysqliConfig;

class Config extends MysqliConfig
{
    /** 复制客户端的 server_id，由调用方指定，避免与其他复制客户端冲突。 */
    protected ?int $serverId = null;

    /** 保存表结构的 SQLite 数据库文件路径。 */
    protected string $sqlitePath = '';

    /** 首次采集或重置前检查源端待决 XA，需要 XA_RECOVER_ADMIN。 */
    protected bool $checkPendingXa = false;

    public function isCheckPendingXa(): bool
    {
        return $this->checkPendingXa;
    }

    public function setCheckPendingXa(bool $checkPendingXa): void
    {
        $this->checkPendingXa = $checkPendingXa;
    }

    public function restore(array $data = []): static
    {
        if (isset($data['serverId']) && !is_int($data['serverId'])) {
            throw new \TypeError('MySQL CDC 配置项类型错误：serverId');
        }
        if (array_key_exists('sqlitePath', $data) && !is_string($data['sqlitePath'])) {
            throw new \TypeError('MySQL CDC 配置项类型错误：sqlitePath');
        }
        if (array_key_exists('checkPendingXa', $data) && !is_bool($data['checkPendingXa'])) {
            throw new \TypeError('MySQL CDC 配置项类型错误：checkPendingXa');
        }
        return parent::restore($data);
    }

    public function getServerId(): ?int
    {
        return $this->serverId;
    }

    public function setServerId(?int $serverId): void
    {
        $this->serverId = $serverId;
    }

    public function getSqlitePath(): string
    {
        return $this->sqlitePath;
    }

    public function setSqlitePath(string $sqlitePath): void
    {
        $this->sqlitePath = $sqlitePath;
    }
}
