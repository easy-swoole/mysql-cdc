<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc;

use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\Mysqli\Config as MysqliConfig;

class Config extends MysqliConfig
{
    /** 复制客户端的 server_id，由调用方指定，避免与其他复制客户端冲突。 */
    protected ?int $serverId = null;

    protected bool $gtidMode = false;
    /** @var list<array{host:string,port:int}> */
    protected array $standby = [];

    /** 保存表结构的 SQLite 数据库文件路径。 */
    protected string $sqlitePath = '';

    /** @var list<string> 精确表名，与正则包含列表同时为空时选择全部。 */
    protected array $tables = [];
    /** @var list<string> 排除优先。 */
    protected array $excludeTables = [];
    /** @var list<string> 对规范化后的裸表名进行 PCRE 匹配。 */
    protected array $tablePatterns = [];
    protected array $excludeTablePatterns = [];

    /** 大事务文件目录。空字符串使用系统临时目录。 */
    protected string $tempDir = '';
    protected int $transactionBufferBytes = BufferOptions::DEFAULT_BYTES;

    /** 普通非空事务的合并确认笔数，1 表示逐笔确认。 */
    protected int $checkpointBatchSize = 1;

    /** 首笔待确认普通业务事务的刷新间隔，单位毫秒。 */
    protected int $checkpointInterval = 1000;

    /** 单组业务事件数和物理日志字节上限，0 表示不限制。 */
    protected int $maxTransactionEvents = 0;
    protected int $maxTransactionBytes = 0;

    /** TRANSACTION_PAYLOAD 内每个事件的字节上限，含事件头。 */
    protected int $maxInnerEventBytes = 0;

    /** 单个 TRANSACTION_PAYLOAD 的累计展开字节上限，包含被过滤的事件。 */
    protected int $maxUncompressedTransactionBytes = 0;

    /** 允许订阅交付缺少部分列的行镜像。 */
    protected bool $allowPartialRowImages = false;

    /** 采集和演进时拒绝新增级联更新或删除的外键。 */
    protected bool $checkCascadingForeignKeys = false;

    /** 只在采集结构时用空临时表探测自动生成的索引。 */
    protected bool $detectImplicitIndexes = false;

    public function setGtidMode(bool $enabled): void
    {
        $this->gtidMode = $enabled;
    }

    public function isGtidMode(): bool
    {
        return $this->gtidMode;
    }

    /** @param list<array{host:string,port:int}> $addresses */
    public function setStandby(array $addresses): void
    {
        $this->standby = $addresses;
    }

    public function getStandby(): array
    {
        return $this->standby;
    }

    /** @internal 仅将配置地址写入断点。 */
    public function address(): array
    {
        return ['host' => $this->getHost(), 'port' => $this->getPort()];
    }

    public function getTables(): array
    {
        return $this->tables;
    }

    public function setTables(array $tables): void
    {
        $this->tables = self::names($tables);
    }

    public function getExcludeTables(): array
    {
        return $this->excludeTables;
    }

    public function setExcludeTables(array $tables): void
    {
        $this->excludeTables = self::names($tables);
    }

    public function getTablePatterns(): array
    {
        return $this->tablePatterns;
    }

    public function setTablePatterns(array $patterns): void
    {
        $this->tablePatterns = self::patterns($patterns);
    }

    public function getExcludeTablePatterns(): array
    {
        return $this->excludeTablePatterns;
    }

    public function setExcludeTablePatterns(array $patterns): void
    {
        $this->excludeTablePatterns = self::patterns($patterns);
    }

    private static function patterns(array $patterns): array
    {
        foreach (self::names($patterns) as $pattern) {
            if (@preg_match($pattern, '') === false) {
                throw new \InvalidArgumentException("无效的表名正则表达式：{$pattern}");
            }
        }
        return $patterns;
    }

    private static function names(array $names): array
    {
        if (!array_is_list($names)) {
            throw new \TypeError('表过滤配置必须是表名列表');
        }
        foreach ($names as $name) {
            if (!is_string($name) || $name === '') {
                throw new \TypeError('表名必须是非空字符串');
            }
        }
        return $names;
    }

    public function getTempDir(): string
    {
        return $this->tempDir === '' ? sys_get_temp_dir() : $this->tempDir;
    }

    public function setTempDir(string $directory): void
    {
        $this->tempDir = $directory;
    }

    public function getTransactionBufferBytes(): int
    {
        return $this->transactionBufferBytes;
    }

    public function setTransactionBufferBytes(int $bytes): void
    {
        $this->transactionBufferBytes = self::positive('transactionBufferBytes', $bytes);
    }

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

    public function getMaxInnerEventBytes(): int
    {
        return $this->maxInnerEventBytes;
    }

    public function setMaxInnerEventBytes(int $bytes): void
    {
        $this->maxInnerEventBytes = self::limit('maxInnerEventBytes', $bytes);
    }

    public function getMaxUncompressedTransactionBytes(): int
    {
        return $this->maxUncompressedTransactionBytes;
    }

    public function setMaxUncompressedTransactionBytes(int $bytes): void
    {
        $this->maxUncompressedTransactionBytes = self::limit('maxUncompressedTransactionBytes', $bytes);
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

    public function isDetectImplicitIndexes(): bool
    {
        return $this->detectImplicitIndexes;
    }

    public function setDetectImplicitIndexes(bool $enabled): void
    {
        $this->detectImplicitIndexes = $enabled;
    }

    public function restore(array $data = []): static
    {
        if (isset($data['serverId']) && !is_int($data['serverId'])) {
            throw new \TypeError('MySQL CDC 配置项类型错误：serverId');
        }
        if (array_key_exists('sqlitePath', $data) && !is_string($data['sqlitePath'])) {
            throw new \TypeError('MySQL CDC 配置项类型错误：sqlitePath');
        }
        if (array_key_exists('tempDir', $data) && !is_string($data['tempDir'])) {
            throw new \TypeError('MySQL CDC 配置项类型错误：tempDir');
        }
        foreach (['checkpointBatchSize', 'checkpointInterval', 'transactionBufferBytes'] as $key) {
            if (array_key_exists($key, $data)) {
                self::positive($key, $data[$key]);
            }
        }
        foreach (['tables', 'excludeTables'] as $key) {
            if (array_key_exists($key, $data)) {
                self::names($data[$key]);
            }
        }
        foreach (['tablePatterns', 'excludeTablePatterns'] as $key) {
            if (array_key_exists($key, $data)) {
                self::patterns($data[$key]);
            }
        }
        foreach (['maxTransactionEvents', 'maxTransactionBytes', 'maxInnerEventBytes', 'maxUncompressedTransactionBytes'] as $key) {
            if (array_key_exists($key, $data)) {
                self::limit($key, $data[$key]);
            }
        }
        foreach (['allowPartialRowImages', 'checkCascadingForeignKeys', 'detectImplicitIndexes'] as $key) {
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
