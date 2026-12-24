<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Runtime;

use Closure;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Schema\Enum\IndexType;
use EasySwoole\MysqlCdc\Schema\Index;
use EasySwoole\MysqlCdc\Schema\Parser\IndexParser;
use EasySwoole\MysqlCdc\Schema\SnapshotCodec;
use Swoole\Coroutine;
use Swoole\Coroutine\Channel;
use Throwable;

/** @internal 单连接批量读取字典，只对独立的逐表索引声明查询并发。 */
final class SchemaSnapshotReader
{
    private const PARALLEL_THRESHOLD = 32;
    private const EXTRA_CONNECTIONS = 3;

    /**
     * @param Closure(string):(array|bool) $query
     * @param null|Closure(Closure):void $withWorker 在独立会话内执行查询任务并关闭连接
     */
    public function __construct(
        private readonly Closure $query,
        private readonly ?Closure $withWorker = null,
    ) {
    }

    /** @return array{array, array} 按表名组织的有序列及库表元数据。 */
    public function read(int $version, bool $detectImplicitIndexes = false): array
    {
        $rows = ($this->query)("SELECT t.TABLE_COLLATION, t.ENGINE, c.TABLE_NAME, c.COLUMN_NAME, c.ORDINAL_POSITION,
                c.COLUMN_TYPE, c.IS_NULLABLE, c.COLUMN_KEY, c.CHARACTER_SET_NAME,
                c.COLLATION_NAME, c.EXTRA, c.GENERATION_EXPRESSION
            FROM information_schema.COLUMNS c
            JOIN information_schema.TABLES t USING (TABLE_SCHEMA, TABLE_NAME)
            WHERE c.TABLE_SCHEMA = DATABASE() AND t.TABLE_TYPE = 'BASE TABLE'
            ORDER BY c.TABLE_NAME, c.ORDINAL_POSITION");
        $tables = [];
        $metadata = [
            'collation' => ($this->query)('SELECT @@collation_database AS db_collation')[0]['db_collation'],
            'tables' => [],
        ];
        foreach ($rows as $row) {
            $name = $row['TABLE_NAME'];
            if (!isset($tables[$name])) {
                $metadata['tables'][$name] = ['collation' => $row['TABLE_COLLATION'], 'indexes' => []];
                $engine = strtoupper($row['ENGINE']);
                if ($engine !== 'INNODB') {
                    $metadata['tables'][$name]['engine'] = $engine;
                }
            }
            unset($row['TABLE_NAME'], $row['TABLE_COLLATION'], $row['ENGINE']);
            $tables[$name][] = SnapshotCodec::normalizeDictionaryColumn($row);
        }
        // COLUMN_KEY 无法表示联合主键顺序，也不能区分部分唯一索引与显式主键。
        $indexes = ($this->query)('SELECT TABLE_NAME, INDEX_NAME, INDEX_TYPE, NON_UNIQUE, COLUMN_NAME, SEQ_IN_INDEX, SUB_PART, COLLATION
            FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE()
            ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX');
        $byTable = [];
        foreach ($indexes as $index) {
            $table = $index['TABLE_NAME'];
            $name = $index['INDEX_NAME'];
            $byTable[$table][$name] ??= [
                'unique' => !(bool) $index['NON_UNIQUE'],
                'type' => $index['INDEX_TYPE'],
            ];
            $byTable[$table][$name]['columns'][] = $index['COLUMN_NAME'];
            if ($index['COLLATION'] === 'D') {
                $byTable[$table][$name]['descending'][$index['SEQ_IN_INDEX'] - 1] = true;
            }
            if ($index['SUB_PART'] !== null) {
                $byTable[$table][$name]['prefixes'][$index['SEQ_IN_INDEX'] - 1] = (int) $index['SUB_PART'];
            }
        }
        $this->readIndexes($byTable, $version, $detectImplicitIndexes);
        foreach ($byTable as $table => $definitions) {
            if (!isset($metadata['tables'][$table])) {
                throw new BootstrapException("索引所属表不在列清单中：{$table}");
            }
            $metadata['tables'][$table] = array_replace($metadata['tables'][$table], $definitions);
        }
        return [$tables, $metadata];
    }

    /** 在原表名下替换索引，协程完成顺序不影响快照顺序。 */
    private function readIndexes(array &$byTable, int $version, bool $detect): void
    {
        if (count($byTable) < self::PARALLEL_THRESHOLD || !$this->withWorker || Coroutine::getCid() < 0) {
            foreach ($byTable as $table => $indexes) {
                $byTable[$table] = self::indexMetadata($this->query, (string) $table, $indexes, $version, $detect);
            }
            return;
        }

        $tables = array_keys($byTable);
        $next = 0;
        $failure = null;
        $read = static function (Closure $query) use ($tables, $version, $detect, &$byTable, &$next, &$failure): void {
            while ($failure === null && isset($tables[$next])) {
                // 领取表名期间没有 I/O，每张表只交给一个协程。
                $table = $tables[$next++];
                $byTable[$table] = self::indexMetadata($query, (string) $table, $byTable[$table], $version, $detect);
            }
        };
        $done = new Channel(self::EXTRA_CONNECTIONS);
        $started = 0;
        try {
            while ($started < self::EXTRA_CONNECTIONS && $failure === null && isset($tables[$next])) {
                $cid = Coroutine::create(function () use ($read, $done, &$failure): void {
                    try {
                        ($this->withWorker)($read);
                    } catch (Throwable $error) {
                        $failure ??= $error;
                    } finally {
                        $done->push(true);
                    }
                });
                if ($cid === false) {
                    throw new BootstrapException('无法启动结构采集协程');
                }
                ++$started;
            }
            $read($this->query);
        } catch (Throwable $error) {
            $failure ??= $error;
        } finally {
            for ($i = 0; $i < $started; ++$i) {
                $done->pop();
            }
        }
        if ($failure !== null) {
            throw $failure;
        }
    }

    /** STATISTICS 不区分默认和显式算法，也没有多个唯一键的声明顺序。 */
    private static function indexMetadata(
        Closure $query, string $table, array $indexes, int $version, bool $detect,
    ): array {
        $quoted = str_replace('`', '``', $table);
        $ddl = $query("SHOW CREATE TABLE `{$quoted}`")[0]['Create Table'];
        $ordered = [];
        foreach (IndexParser::fromShowCreate($ddl, $version) as $name => $declaration) {
            $index = $indexes[$name] ?? throw new BootstrapException("数据字典缺少索引：{$table}.{$name}");
            if ($declaration->explicitAlgorithm && in_array($declaration->kind, [IndexType::BTREE, IndexType::HASH], true)) {
                if ($declaration->kind->name !== $index['type']) {
                    throw new BootstrapException("索引算法与数据字典不一致：{$table}.{$name}");
                }
                $index['explicitAlgorithm'] = true;
            }
            $ordered[$name] = SnapshotCodec::decodeIndex($index);
            unset($indexes[$name]);
        }
        if ($indexes) {
            throw new BootstrapException("建表语句缺少索引：{$table}." . array_key_first($indexes));
        }
        $metadata = ['indexes' => array_map(static fn(Index $index) => $index->toArray(), $ordered)];
        if ($detect) {
            $implicit = ImplicitIndexDetector::detect($query, $table, $ordered);
            if ($implicit) {
                $metadata['implicitIndexes'] = $implicit;
            }
        }
        return $metadata;
    }
}
