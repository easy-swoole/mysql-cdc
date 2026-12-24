<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\AbstractInterface\EventDataInterface;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;

final class Query implements EventDataInterface
{
    private function __construct(
        public readonly int $threadId,
        public readonly int $executionTime,
        public readonly int $errorCode,
        public readonly string $database,
        public readonly string $sql,
        public readonly string $statusVariables,
        public readonly int|string|null $sqlMode,
        public readonly ?int $clientCharset,
        public readonly ?int $connectionCollation,
        public readonly ?int $serverCollation,
        public readonly ?int $utf8mb4Collation,
        public readonly ?bool $explicitDefaultsForTimestamp,
        public readonly int|string|null $ddlXid,
    ) {
    }

    public static function decode(Reader $body): self
    {
        $thread = $body->uint32();
        $seconds = $body->uint32();
        $dbLength = $body->uint8();
        $error = $body->uint16();
        $status = $body->take($body->uint16());
        $database = $body->terminated($dbLength);
        if (!$body->remaining()) {
            throw new BinlogException('QUERY 缺少 SQL');
        }
        $vars = new Reader($status);
        $mode = $charset = $connection = $server = $utf8mb4 = $explicit = $xid = null;
        // 状态变量各自有独立的编码，没有通用长度字段。不能猜测未知变量的长度。
        while ($vars->remaining()) {
            $code = $vars->uint8();
            switch ($code) {
                case 1: // Q_SQL_MODE_CODE
                    $mode = $vars->uint64();
                    break;
                case 4: // Q_CHARSET_CODE
                    $charset = $vars->uint16();
                    $connection = $vars->uint16();
                    $server = $vars->uint16();
                    break;
                case 16: // Q_EXPLICIT_DEFAULTS_FOR_TIMESTAMP
                    $explicit = (bool) $vars->uint8();
                    break;
                case 18: // Q_DEFAULT_COLLATION_FOR_UTF8MB4
                    $utf8mb4 = $vars->uint16();
                    break;
                case 17: // Q_DDL_LOGGED_WITH_XID
                    $xid = $vars->uint64();
                    break;
                case 2: // Q_CATALOG_CODE
                    $length = $vars->uint8();
                    if ($length) {
                        $vars->terminated($length);
                    }
                    break;
                case 5: // Q_TIME_ZONE_CODE
                case 6: // Q_CATALOG_NZ_CODE
                    $vars->take($vars->uint8());
                    break;
                case 11: // Q_INVOKER
                    $vars->take($vars->uint8());
                    $vars->take($vars->uint8());
                    break;
                case 12: // Q_UPDATED_DB_NAMES，超出上限只写标记，无库名列表。
                    $count = $vars->uint8();
                    if ($count !== 254) {
                        for ($i = 0; $i < $count; ++$i) {
                            $vars->nullTerminated();
                        }
                    }
                    break;
                default:
                    $vars->take(match ($code) {
                        0, 3 => 4, // FLAGS2、AUTO_INCREMENT
                        7, 8 => 2, // LC_TIME_NAMES、库排序规则
                        9 => 8, // TABLE_MAP_FOR_UPDATE
                        13 => 3, // MICROSECONDS
                        19, 20 => 1, // 强制主键、表加密
                        default => throw new BinlogException("不支持的 QUERY 状态变量：{$code}"),
                    });
            }
        }
        return new self($thread, $seconds, $error, $database, $body->rest(), $status,
            $mode, $charset, $connection, $server, $utf8mb4, $explicit, $xid);
    }
}
