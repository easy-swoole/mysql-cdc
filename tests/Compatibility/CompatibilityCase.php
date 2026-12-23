<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Compatibility;

use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\StartupMode;
use EasySwoole\MysqlCdc\Tests\Support\MySqlTestCase;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\Mysqli\Protocol\Connection;
use Swoole\Timer;

/** 只使用本机隔离库。写入与订阅使用独立连接，每次续读重新构造消费者。 */
abstract class CompatibilityCase extends MySqlTestCase
{
    protected function scenario(string $columns, callable $test, bool $all = false): void
    {
        $table = 'compat_' . bin2hex(random_bytes(5));
        $this->config->setServerId(19172);
        $this->config->setDatabase('cdc_test');
        $this->config->setSqlitePath(tempnam(sys_get_temp_dir(), 'cdc-compat-'));
        $this->config->setTables($all ? [] : [$table]);
        $this->runInCoroutine(function () use ($table, $columns, $test): void {
            $sql = new Connection($this->config);
            $sql->connect();
            try {
                $sql->query("CREATE TABLE {$table} (id INT PRIMARY KEY, {$columns}) ENGINE=InnoDB");
                $test($sql, new MysqlCdc($this->config), $table);
            } finally {
                $sql->query("DROP TABLE IF EXISTS {$table}, {$table}_copy, {$table}_old");
                $sql->close();
                $this->removeCheckpoint();
            }
        });
    }

    protected function until(string $table, int $id): array
    {
        $rows = [];
        $cdc = new MysqlCdc($this->config);
        $timer = Timer::after(15000, $cdc->stop(...));
        try {
            $cdc->setOnTransaction(static function (Transaction $tx) use ($table, $id, $cdc, &$rows): void {
                foreach ($tx->getEvents() as $event) {
                    $row = $event->getAfter();
                    if ($row === null) {
                        continue;
                    }
                    $rows[] = [$event->getTable(), $row];
                    if ($table === $event->getTable() && ($row['id'] ?? null) === $id) {
                        $cdc->stop();
                    }
                }
            })->subscribe(StartupMode::RESUME);
        } finally {
            if (Timer::exists($timer)) {
                Timer::clear($timer);
            }
        }
        self::assertNotEmpty($rows, '未收到标记行');
        self::assertSame($id, end($rows)[1]['id'] ?? null);
        return $rows;
    }

    protected function verifyColumns(Connection $sql, MysqlCdc $cdc, string $table): void
    {
        $actual = SchemaRepository::fromCheckpoint($cdc->getCheckpoint())->getTable('cdc_test', $table);
        $expected = $sql->query("SELECT COLUMN_NAME, COLUMN_TYPE, CHARACTER_SET_NAME, COLLATION_NAME, IS_NULLABLE
            FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='{$table}'
            ORDER BY ORDINAL_POSITION");
        self::assertSame(array_column($expected, 'COLUMN_NAME'), $actual->getColumnNames());
        foreach ($expected as $definition) {
            $column = $actual->getColumn($definition['COLUMN_NAME']);
            foreach ($definition as $key => $value) {
                self::assertSame($value, $column[$key], $key);
            }
        }
        self::assertSame(['id'], $actual->getPrimaryKey());
    }
}
