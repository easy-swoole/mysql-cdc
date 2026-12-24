<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use Closure;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use Throwable;

/** @internal 在采集会话的空副本上观察 MySQL 是否自动淘汰已有索引。 */
final class ImplicitIndexDetector
{
    private const INDEX_LIMIT = 64;
    private const COMPRESSED_TEMP_TABLE = 3500;

    /** 采集与刷新共用候选范围，表达式所在列在字典中为 null。 */
    public static function isCandidate(array $index): bool
    {
        return !$index['unique'] && ($index['type'] ?? 'BTREE') === 'BTREE'
            && empty($index['prefixes']) && !in_array(null, $index['columns'], true);
    }

    /** @return list<string> 按原表索引顺序返回，列序相同的多个索引共用一个探测键。 */
    public static function detect(Closure $query, string $table, array $indexes): array
    {
        $groups = [];
        foreach ($indexes as $name => $index) {
            if (!self::isCandidate($index)) {
                continue;
            }
            $columns = implode(',', array_map(self::quote(...), $index['columns']));
            $groups[$columns][] = $name;
        }
        if (!$groups) {
            return [];
        }
        $room = self::INDEX_LIMIT - count($indexes);
        if ($room <= 0) {
            throw new BootstrapException("表 {$table} 没有可供探测的索引名额");
        }
        $implicit = [];
        try {
            foreach (array_chunk($groups, $room, true) as $batch) {
                $implicit += self::probe($query, $table, $indexes, $batch);
            }
        } catch (MySqlException $error) {
            throw new BootstrapException("探测表 {$table} 的隐式索引失败：" . $error->getMessage(), 0, $error);
        }
        return array_map('strval', array_keys(array_intersect_key($indexes, $implicit)));
    }

    private static function quote(string $name): string
    {
        return '`' . str_replace('`', '``', $name) . '`';
    }

    /** 每批使用独立副本，避免前一批探测键占用名额或改变下一批的初始状态。 */
    private static function probe(Closure $query, string $table, array $indexes, array $batch): array
    {
        $prefix = 'cdc_probe_' . bin2hex(random_bytes(12));
        $temp = self::quote($prefix);
        $add = $probes = $candidates = [];
        foreach ($batch as $columns => $names) {
            $name = $prefix . '_' . count($add);
            $add[] = 'ADD UNIQUE INDEX ' . self::quote($name) . " ({$columns})";
            $probes[$name] = ['unique' => true, 'columns' => $indexes[$names[0]]['columns']];
            foreach ($names as $original) {
                $candidates[$original] = true;
            }
        }

        $create = "CREATE TEMPORARY TABLE {$temp} LIKE " . self::quote($table);
        $created = false;
        $removed = null;
        try {
            $created = self::tryCreate($query, $create);
            if (!$created) {
                // 副本仍可能保留压缩选项。恢复严格模式后须在探测 ALTER 中一并清除。
                $query('SET SESSION innodb_strict_mode = OFF');
                try {
                    $query($create);
                    $created = true;
                } finally {
                    self::cleanup($query, 'SET SESSION innodb_strict_mode = ON', !$created);
                }
                array_unshift($add, 'ROW_FORMAT=DYNAMIC', 'KEY_BLOCK_SIZE=0');
            }
            self::check($table, $query("SHOW INDEX FROM {$temp}"), $indexes);
            $query("ALTER TABLE {$temp} " . implode(', ', $add));
            $removed = self::check($table, $query("SHOW INDEX FROM {$temp}"), $indexes + $probes, $candidates);
        } finally {
            if ($created) {
                self::cleanup($query, "DROP TEMPORARY TABLE {$temp}", $removed === null);
            }
        }
        return $removed;
    }

    /** 仅在严格模式阻止创建压缩副本时返回 false，允许当前会话重试一次。 */
    private static function tryCreate(Closure $query, string $create): bool
    {
        try {
            $query($create);
            return true;
        } catch (MySqlException $error) {
            if ($error->getCode() !== self::COMPRESSED_TEMP_TABLE
                || (int) $query('SELECT @@SESSION.innodb_strict_mode AS strict_mode')[0]['strict_mode'] !== 1) {
                throw $error;
            }
            return false;
        }
    }

    /** 断线时恢复和清理也可能失败，保留最初的异常及其传输故障分类。 */
    private static function cleanup(Closure $query, string $sql, bool $alreadyFailed): void
    {
        try {
            $query($sql);
        } catch (Throwable $error) {
            if (!$alreadyFailed) {
                throw $error;
            }
        }
    }

    /** 仅本批候选允许整体消失。截断、列序变化或缺少探测键都不能作为隐式来源的证据。 */
    private static function check(string $table, array $rows, array $expected, array $removable = []): array
    {
        $seen = [];
        foreach ($rows as $row) {
            $name = $row['Key_name'];
            $index = $expected[$name] ?? null;
            $offset = $seen[$name] ?? 0;
            if (!$index || (int) $row['Seq_in_index'] !== $offset + 1
                || !array_key_exists($offset, $index['columns'])
                || $row['Column_name'] !== $index['columns'][$offset]
                || (bool) $row['Non_unique'] === $index['unique']
                || $row['Index_type'] !== ($index['type'] ?? 'BTREE')
                || ($row['Sub_part'] === null ? null : (int) $row['Sub_part']) !== ($index['prefixes'][$offset] ?? null)) {
                throw new BootstrapException("表 {$table} 的临时索引定义不一致：{$name}");
            }
            $seen[$name] = $offset + 1;
        }
        $removed = [];
        foreach ($expected as $name => $index) {
            if (!isset($seen[$name]) && isset($removable[$name])) {
                $removed[$name] = true;
            } elseif (($seen[$name] ?? 0) !== count($index['columns'])) {
                throw new BootstrapException("表 {$table} 的临时索引缺失或不完整：{$name}");
            }
        }
        return $removed;
    }
}
