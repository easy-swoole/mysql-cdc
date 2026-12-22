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

    /** 普通非空事务的合并确认笔数，1 表示逐笔确认。 */
    protected int $checkpointBatchSize = 1;

    /** 首笔待确认普通业务事务的刷新间隔，单位毫秒。 */
    protected int $checkpointInterval = 1000;

    /** 单组业务事件数和物理日志字节上限，0 表示不限制。 */
    protected int $maxTransactionEvents = 0;
    protected int $maxTransactionBytes = 0;

    /** 允许订阅交付缺少部分列的行镜像。 */
    protected bool $allowPartialRowImages = false;

    /** 采集和演进时拒绝新增级联更新或删除的外键。 */
    protected bool $checkCascadingForeignKeys = false;

    public function getCheckpointBatchSize(): int
    {
        return $this->checkpointBatchSize;
    }

    public function setCheckpointBatchSize(int $size): void
    {
        $this->checkpointBatchSize = self::positive('checkpointBatchSize', $size);
    }

    /** @internal 空闲时由复制心跳检查批次期限，逐笔模式保留原周期。 */
    public function subscriptionHeartbeat(): float
    {
        return $this->checkpointBatchSize === 1 ? 1.0 : min(1.0, max(0.1, $this->checkpointInterval / 1000));
    }

    public function getCheckpointInterval(): int
    {
        return $this->checkpointInterval;
    }

    public function setCheckpointInterval(int $milliseconds): void
    {
        $this->checkpointInterval = self::positive('checkpointInterval', $milliseconds);
    }

    private static function positive(string $name, int $value): int
    {
        if ($value < 1) {
            throw new \InvalidArgumentException("{$name} 必须为正整数");
        }
        return $value;
    }

    public function getMaxTransactionEvents(): int
    {
        return $this->maxTransactionEvents;
    }

    public function setMaxTransactionEvents(int $events): void
    {
        $this->maxTransactionEvents = self::limit('maxTransactionEvents', $events);
    }

    public function getMaxTransactionBytes(): int
    {
        return $this->maxTransactionBytes;
    }

    public function setMaxTransactionBytes(int $bytes): void
    {
        $this->maxTransactionBytes = self::limit('maxTransactionBytes', $bytes);
    }

    private static function limit(string $name, int $value): int
    {
        if ($value < 0) {
            throw new \InvalidArgumentException("{$name} 必须为非负整数");
        }
        return $value;
    }

    public function isAllowPartialRowImages(): bool
    {
        return $this->allowPartialRowImages;
    }

    public function setAllowPartialRowImages(bool $allow): void
    {
        $this->allowPartialRowImages = $allow;
    }

    public function isCheckCascadingForeignKeys(): bool
    {
        return $this->checkCascadingForeignKeys;
    }

    public function setCheckCascadingForeignKeys(bool $check): void
    {
        $this->checkCascadingForeignKeys = $check;
    }

    public function restore(array $data = []): static
    {
        if (isset($data['serverId']) && !is_int($data['serverId'])) {
            throw new \TypeError('MySQL CDC 配置项类型错误：serverId');
        }
        if (array_key_exists('sqlitePath', $data) && !is_string($data['sqlitePath'])) {
            throw new \TypeError('MySQL CDC 配置项类型错误：sqlitePath');
        }
        foreach (['checkpointBatchSize', 'checkpointInterval'] as $key) {
            if (array_key_exists($key, $data)) {
                self::positive($key, $data[$key]);
            }
        }
        foreach (['maxTransactionEvents', 'maxTransactionBytes'] as $key) {
            if (array_key_exists($key, $data)) {
                self::limit($key, $data[$key]);
            }
        }
        foreach (['allowPartialRowImages', 'checkCascadingForeignKeys'] as $key) {
            if (array_key_exists($key, $data) && !is_bool($data[$key])) {
                throw new \TypeError("MySQL CDC 配置项类型错误：{$key}");
            }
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
