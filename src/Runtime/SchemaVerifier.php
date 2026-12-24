<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\DdlScope;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\QueryClassifier;
use EasySwoole\MysqlCdc\Binlog\QueryKind;
use EasySwoole\MysqlCdc\Binlog\TransactionPayload;
use EasySwoole\MysqlCdc\Binlog\ViewChangeGroup;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\TransactionLimits;

/** @internal 共用连续性检查，分段判断历史结构适用性和采集窗口安全性。 */
final class SchemaVerifier
{
    public static function verifyReset(
        array $current, BinlogScanner $scanner, Checkpoint $checkpoint, array $upper,
        string $file, int $position, int $end, ?TransactionLimits $limits = null,
    ): void {
        $names = array_column($current, 'Log_name');
        $h = array_search($upper['Log_name'], $names, true);
        $p0 = array_search($file, $names, true);
        if ($h === false || $p0 === false || $p0 < $h
            || ($p0 === $h && $position < (int) $upper['File_size'])) {
            throw BinlogHistory::mismatch($file, $position);
        }
        if ($checkpoint->file === $file && $checkpoint->position === $end) {
            return;
        }
        $events = $scanner->range($checkpoint, $file, $end, DecodeMode::SCHEMA);
        self::verifySchema($checkpoint, $current, $file, $position, $events, $limits);
    }

    /** @internal 从 E 到 P1 共用一次连续扫描。P0 前判断适用性，之后执行采集窗口规则。 */
    public static function verifySchema(
        Checkpoint $from, array $logs, string $file, int $position, iterable $events,
        ?TransactionLimits $limits = null,
    ): void {
        $history = new BinlogHistory();
        $history->rememberFiles($logs);
        $scope = new DdlScope(new SchemaContext($from->database, $from->lowerCaseTableNames === 1));
        $version = null;
        $view = new ViewChangeGroup();
        $reached = $from->file === $file && $from->position === $position;
        $groupEnd = $beginAt = null;
        $stream = $history->track($from, $events);
        foreach (TransactionPayload::expand($stream, DecodeMode::SCHEMA, $from->file, $limits) as $event) {
            $type = $event->type;
            if ($type === EventType::FORMAT_DESCRIPTION) {
                $version = ServerVersion::number($event->data->serverVersion)
                    ?? throw new BootstrapException("无法识别源版本：{$event->data->serverVersion}");
            }
            if ($type->isHeartbeat()) {
                continue;
            }
            $location = "{$history->file}:{$event->nextPosition}";
            try {
                $control = $type === EventType::QUERY && $event->data->errorCode === 0
                    ? QueryClassifier::transactionControl($event->data->sql) : null;
                $viewChange = $view->accept($event, $control);
                if ($type === EventType::ROTATE) {
                    $groupEnd = null;
                    continue;
                }
                if ($type->isGroupHeader()) {
                    $length = $event->data->transactionLength();
                    $groupEnd = $length === null ? null : $event->startPosition() + $length;
                }
                // 载荷内事件共享外层终点，内部顺序由 TransactionPayload 核对。
                $beginAt = $control === QueryKind::BEGIN && $event->payloadLast === null ? $location : null;
                if ($beginAt !== null && ($event->nextPosition === $groupEnd
                    || ($history->file === $file && $event->nextPosition === $position))) {
                    throw new BootstrapException('BEGIN 不能作为事务组或采集区间的终点');
                }
                if ($reached) {
                    // 从 P0 直接读取时，源端仍会先发送起始格式描述。
                    if (!$viewChange && $type !== EventType::FORMAT_DESCRIPTION) {
                        self::checkConcurrentWrite($event, $control);
                    }
                    continue;
                }
                if ($type === EventType::QUERY) {
                    if ($scope->affectsStructure($event->data, $version)) {
                        throw new BootstrapException('目标 GTID 之后存在相关 DDL，当前表结构不适用于该位置');
                    }
                } elseif (!$viewChange && !in_array($type, [
                    EventType::FORMAT_DESCRIPTION, EventType::GTID, EventType::GTID_TAGGED,
                    EventType::ANONYMOUS_GTID, EventType::STOP, EventType::PREVIOUS_GTIDS,
                    EventType::TABLE_MAP, EventType::ROWS_QUERY, EventType::WRITE_ROWS,
                    EventType::UPDATE_ROWS, EventType::PARTIAL_UPDATE_ROWS, EventType::DELETE_ROWS, EventType::XID, EventType::XA_PREPARE,
                ], true)) {
                    throw new BootstrapException('无法确认目标 GTID 后的事件是否影响结构');
                }
            } catch (SchemaException | BootstrapException $error) {
                throw new BootstrapException("{$location} " . $error->getMessage(), 0, $error);
            }
            $reached = $event->payloadLast !== false && $history->file === $file && $event->nextPosition === $position;
            if ($reached) {
                $view->finish();
                $view = new ViewChangeGroup();
            }
        }
        $view->finish();
        if ($beginAt !== null) {
            throw new BootstrapException("{$beginAt} 采集区间不能在 BEGIN 后结束");
        }
        if (!$reached || $history->file !== $file) {
            throw BinlogHistory::mismatch($file, $position);
        }
    }

    /** 视图变更组另行检查，其他事件仅放行普通 ROW 事务。 */
    private static function checkConcurrentWrite(Event $event, ?QueryKind $control): void
    {
        $safe = match ($event->type) {
            EventType::GTID, EventType::GTID_TAGGED, EventType::ANONYMOUS_GTID,
            EventType::TABLE_MAP, EventType::ROWS_QUERY, EventType::WRITE_ROWS,
            EventType::UPDATE_ROWS, EventType::PARTIAL_UPDATE_ROWS, EventType::DELETE_ROWS, EventType::XID => true,
            EventType::QUERY => $control !== null,
            default => false,
        };
        if (!$safe) {
            throw new BootstrapException('采集期间存在 DDL、XA 或无法确认的事件，请重新初始化');
        }
    }
}
