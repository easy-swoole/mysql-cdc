<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use EasySwoole\MysqlCdc\Binlog\BinlogHistory;
use EasySwoole\MysqlCdc\Binlog\DdlScope;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\Event;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Payload\TransactionPayload;
use EasySwoole\MysqlCdc\Binlog\QueryClassifier;
use EasySwoole\MysqlCdc\Binlog\QueryKind;
use EasySwoole\MysqlCdc\Binlog\Transaction\TransactionBoundary;
use EasySwoole\MysqlCdc\Binlog\Transaction\ViewChangeGroup;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Schema\SchemaContext;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use EasySwoole\MysqlCdc\ServerVersion;
use EasySwoole\MysqlCdc\TransactionLimits;

/** @internal 共用连续性检查，分段判断历史结构适用性和采集窗口安全性。 */
final class SchemaVerifier
{
    /** 刷新替换整个库。索引同名同定义也可能已被重建，不能据此继承来源。 */
    public static function verifyRefresh(Checkpoint $old, Checkpoint $fresh, bool $detected): void
    {
        if ($detected || !self::hasImplicitIndexes($old)) {
            return;
        }
        foreach ($fresh->schemaMetadata['tables'] ?? [] as $table => $metadata) {
            foreach ($metadata['indexes'] as $name => $index) {
                if (SnapshotCodec::decodeIndex($index)->isImplicitCandidate()) {
                    throw new BootstrapException("旧断点含隐式索引，刷新时未探测候选索引 {$table}.{$name}，请开启 setDetectImplicitIndexes(true)");
                }
            }
        }
    }

    private static function hasImplicitIndexes(Checkpoint $checkpoint): bool
    {
        foreach ($checkpoint->schemaMetadata['tables'] ?? [] as $metadata) {
            if (!empty($metadata['implicitIndexes'])) {
                return true;
            }
        }
        return false;
    }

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
        $boundary = new TransactionBoundary();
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
                    ? QueryClassifier::control(trim($event->data->sql, " \t\r\n;")) : null;
                $ordinary = in_array($control, [QueryKind::BEGIN, QueryKind::COMMIT, QueryKind::ROLLBACK], true)
                    ? $control : null;
                $viewChange = $view->accept($event, $ordinary);
                $boundary->accept($event, $history->file, $control);
                if ($type === EventType::ROTATE) {
                    continue;
                }
                if ($reached) {
                    // 从 P0 直接读取时，源端仍会先发送起始格式描述。
                    if (!$viewChange && $type !== EventType::FORMAT_DESCRIPTION) {
                        self::checkConcurrentWrite($event, $ordinary);
                    }
                    continue;
                }
                if ($type === EventType::QUERY) {
                    if ($control === null && $scope->affectsStructure($event->data, $version)) {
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
            } catch (BinlogException $error) {
                throw new BinlogException("{$location} " . $error->getMessage(), 0, $error);
            } catch (SchemaException | BootstrapException $error) {
                throw new BootstrapException("{$location} " . $error->getMessage(), 0, $error);
            }
            $reached = $event->payloadLast !== false && $history->file === $file && $event->nextPosition === $position;
            if ($reached) {
                self::finish($view, $boundary, $location);
                $view = new ViewChangeGroup();
            }
        }
        self::finish($view, $boundary, $location ?? "{$file}:{$position}");
        if (!$reached || $history->file !== $file) {
            throw BinlogHistory::mismatch($file, $position);
        }
    }

    private static function finish(ViewChangeGroup $view, TransactionBoundary $boundary, string $location): void
    {
        $view->finish();
        try {
            $boundary->finish();
        } catch (BinlogException $error) {
            throw new BootstrapException("{$location} " . $error->getMessage(), 0, $error);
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
