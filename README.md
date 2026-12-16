# easyswoole/mysql-cdc

基于 Swoole 协程读取 MySQL binlog。当前提供首次订阅快照、断点校验和原始事件流，已提供可独立调用的内存表结构仓库。原始事件流尚未自动应用 DDL，也未实现行数据解码、下游确认及消费位点推进。

## 运行

在项目目录执行 `composer install`。示例需要在 Swoole 协程内运行，源库账号需要能读取目标库全部表的元数据、查看 binlog 状态并请求复制流。请为每个复制客户端分配唯一的非零 `serverId`，为每个订阅指定独立、持久化的 SQLite 文件。

```php
<?php

use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\MysqlCdc;

require __DIR__ . '/vendor/autoload.php';

Swoole\Coroutine\run(static function (): void {
    $cdc = new MysqlCdc(new Config([
        'host' => '127.0.0.1',
        'port' => 3306,
        'user' => 'cdc',
        'password' => (string) getenv('MYSQL_PASSWORD'),
        'database' => 'shop',
        'serverId' => 10001,
        'compress' => true, // 可选，默认关闭 MySQL 网络协议压缩
        'sqlitePath' => __DIR__ . '/shop.sqlite',
    ]));

    foreach ($cdc->events() as $event) {
        printf("事件类型 %d，事件头中的下一位置 %d\n", $event->type, $event->nextPosition);
    }
});
```

- `initialize()` 可以单独调用，返回包含源实例 UUID、数据库名、日志文件、位置和有序列定义的 `Checkpoint`。通过 `$checkpoint->tables['orders']` 查看表结构。首次订阅不读取已有业务行。
- `events()` 从开始迭代时自动初始化。它读取整个实例的事件，包含其他库的事件、轮转、格式描述和心跳。`database` 只限定采集表结构的范围。事件的 `raw` 保留完整 binlog 事件字节，包含源端附加的校验码，当前仅校验长度。
- 事件头的 `nextPosition` 可能为零，不能单独作为断点。当前读取不写回消费进度，重新调用会从同一初始断点重读。应用不能使用初始列定义直接映射后续 DDL 之后的行。
- 连接或读取出错时异常向上传递。结束迭代时应释放生成器以关闭复制连接。

## 内存表结构与 DDL

`SchemaRepository` 在 PHP 内存里应用已经由 MySQL 执行成功的 DDL，无需辅助数据库。以下示例从空仓库开始，接入订阅时用 `SchemaRepository::fromCheckpoint($cdc->initialize())` 加载历史断点。

```php
use EasySwoole\MysqlCdc\Schema\Parser\DdlParser;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;

$schema = new SchemaRepository();
$schema->apply('shop', 'CREATE TABLE orders (id INT PRIMARY KEY, name VARCHAR(40))');
$before = $schema->getTable('shop', 'orders');
$statement = DdlParser::parse('ALTER TABLE orders ADD price DECIMAL(12,2) AFTER id, RENAME COLUMN name TO title');
$schema->applyStatement('shop', $statement);
$after = $schema->getTable('shop', 'orders');

$before->getColumnNames(); // ['id', 'name']
$after->getColumnNames();  // ['id', 'price', 'title']
$after->getPrimaryKey();   // ['id']
$after->getColumn('price')['COLUMN_TYPE']; // decimal(12,2)
$price = $after->columns()[1]->columnType;
$price->precision; // 12
$price->scale;     // 2
$after->indexes()['PRIMARY']->columns; // ['id']

$snapshot = $schema->snapshot('shop');
$copy = new SchemaRepository();
$copy->load('shop', $snapshot['tables'], $snapshot['metadata']);
```

### 解析与构建

1. `DdlParser::parse($sql, $serverVersion, $sqlMode)` 只读取 SQL 和本次解析的版本、模式，返回不可变的 `DdlStatement`。库名省略时保留空值。`ColumnDefinition` 保留尚未确定的可空性、字符集、排序规则和十六进制枚举成员。
2. `SchemaRepository::applyStatement($database, $statement)` 结合当前结构应用声明。同一份声明可在不同的库上使用。`SchemaApplier` 先解析库表名称，`TableEditor` 再处理表选项、列定义和列位置。每个原列在同一条语句内保持独立身份，旧索引按最终列序重新绑定，新增索引按最终列名解析。
3. 仓库在整条语句成功后发布新表。`Table::columns()` 和 `indexes()` 返回结构化对象。`getColumns()`、`getIndexes()`、`snapshot()` 和 `load()` 保留原有数组接口。`Table::$engine` 为大写引擎名，`Index::$kind` 为实际生效的索引类型。

同一条 `ALTER TABLE` 中多次 `RENAME TO` 只采用最后一个目标，中间名称可以已被占用。独立的 `RENAME TABLE` 按声明顺序逐对改名。移动列时若 `AFTER` 引用了自身，仓库抛出 `SchemaException` 并保留原表。

`MEMORY` 表的普通索引默认使用 `HASH`，InnoDB 和 MyISAM 默认使用 `BTREE`。切换引擎时，默认索引跟随新引擎，显式指定的 `USING BTREE` 则保留。快照中 `type` 可为 `HASH`、`FULLTEXT` 或 `SPATIAL`，`BTREE` 省略该字段。引擎接受的显式 BTREE 或 HASH 声明会记录 `explicitAlgorithm=true`。

### 适用范围

- `apply($database, $sql, ?int $serverVersion = null, string $sqlMode = '')` 每次接收一条源端执行成功的语句。多子句 ALTER、跨库改名均在整条语句成功后发布。遇到 `SchemaException` 时应停止消费并保留已确认的断点。
- 支持库表创建、改名、删除、LIKE、TRUNCATE、增删改列和同一条 ALTER 交换列名。用有序列、索引成员和前缀长度维护解码信息。识别分区定义及维护、表选项、字符集转换、空间类型、不可见列、常见生成列表达式、函数索引和外键辅助索引。
- 遇到 `/*!80023 INVISIBLE */` 这类版本条件，须传入源端的数字版本，如 MySQL 8.4.13 对应 `80413`。不提供版本时遇到条件注释会抛出异常。`sqlMode` 使用事件发生时的会话值，处理 `ANSI_QUOTES`、`NO_BACKSLASH_ESCAPES` 和 `REAL_AS_FLOAT`。参数只影响当前语句。
- 默认区分库表名大小写。源端 `lower_case_table_names=1` 时可用 `new SchemaRepository(lowerCaseTableNames: true)` 或 `SchemaRepository::fromCheckpoint($checkpoint, true)`，重载时保持相同设置。该模式转换 ASCII 库表名，未实现模式 2 的大小写规则。
- 建表未指定引擎或快照缺少 `engine` 时按 `INNODB` 处理。导入非 InnoDB 表时需提供实际引擎。仅有 `STATISTICS.INDEX_TYPE` 无法区分默认算法与显式指定的同名算法，旧快照也无法还原该信息。
- 空仓库未指定库排序规则时采用 `utf8mb4_0900_ai_ci`。从断点启动时使用采集的库和表默认排序规则。旧快照缺少索引或表排序规则时无法安全应用相关 ALTER。对本地解析时推导出的外键隐式索引，快照会保存其来源。初始快照只有 `STATISTICS` 时，无法区分已有显式索引和隐式索引。
- 生成列保留虚拟或存储属性。常见算术、字符串和 JSON 表达式可规范化。对于超出格式化范围的表达式，保留括号内的 SQL 文本并将 `attributes->expressionNormalized` 设为 `false`，快照用表级 `rawExpressions` 记录对应列名。函数索引的表达式位置以 `null` 保留。解析器不保存默认值内容、检查约束表达式、索引方向或分区边界。涉及 SJIS 等字符集的十六进制枚举成员需要 `ext-iconv`，无法转换时会拒绝该语句。
- 原始 `CREATE TABLE ... SELECT` 缺少结果列定义时拒绝应用。可处理 ROW 日志中带完整列定义、结尾为 `START TRANSACTION` 的建表事件。清空、交换、删除分区可能改变行数据，结构仓库只负责结构变化。请勿用它校验任意 SQL 的合法性。
- `snapshot()` 只导出内存状态。运行 `apply()` 不会修改 SQLite 或确认消费位点，历史版本持久化和 QueryEvent 自动分发尚未接入。

## 网络协议压缩

将 `compress` 设为 `true`，或调用 `$config->setCompress(true)`。启动查询和 binlog 复制连接都会通过 mysqli 请求 zlib 压缩，可以同时启用 TLS。实际启用情况取决于服务端协商结果。服务端没有提供 zlib 能力且允许未压缩连接时，会使用未压缩连接。

网络压缩只影响传输。当前仍要求源库关闭 binlog 事务压缩（`binlog_transaction_compression=OFF`）。

## 启动条件和限制

首次启动会在读取表结构前后比较 binlog 文件名和位置。期间发生任何已记录的写入或轮转都会导致初始化失败，不保存该次快照。建议选择低写入时段首次启动。必须保证所有相关 DDL 都写入 binlog，并且订阅账号能看到目标库全部列。

重启后直接加载 SQLite 中的旧结构，检查源实例、数据库、日志文件及位置范围。断点文件被清理后会停止。不要删除 SQLite 文件来恢复订阅，文件不存在会建立新的起点。

已在 MySQL 8.4.13 验证。MySQL 8.0 使用 `SHOW MASTER STATUS` 分支，要求实例提供 `binlog_transaction_compression` 等变量，尚未实测。启动时检查全局 ROW、FULL 行镜像、空行值选项及关闭事务压缩。写入连接的会话设置可能不同。

复制适配类依赖 `easyswoole/mysqli ^5.1.11` 的内部协议类，5.1.11 修复了压缩复制流跨多次刷新时的包序号误报。升级 mysqli 后应重跑集成测试。

## 测试

通过 `composer install` 安装开发依赖后，使用 PHPUnit 10.5 运行测试。默认执行两个测试套件。未设置 `CDC_TEST_PORT` 时，PHPUnit 会跳过集成测试。

```sh
composer test
composer test:unit
# 只运行内存表结构的离线测试
vendor/bin/phpunit --testsuite unit --group ddl

# 单独检查仓库恢复、大小写规则和失败回滚，无需 SQLite 数据文件
vendor/bin/phpunit tests/Unit/Schema/SchemaRepositoryTest.php
# 检查列与索引变更
vendor/bin/phpunit tests/Unit/Schema --filter 'TableEvolutionTest|IndexResolverTest'
# 逐步重放本地 DDL 并核对固定预期
vendor/bin/phpunit tests/Unit/Schema/DdlRegressionTest.php --filter '本地/'

# 只运行结构对照，连接下方说明中的隔离 MySQL
vendor/bin/phpunit --testsuite integration --group ddl

# 列出所有离线 DDL 用例，含上游文件名、行号或方法名
vendor/bin/phpunit tests/Unit/Schema --list-tests
# 只跑 Canal 和 Maxwell 的回归
vendor/bin/phpunit --testsuite unit --filter 'Canal/|Maxwell/'
# 单独重跑某个文件或方法
vendor/bin/phpunit --testsuite unit --filter 'Canal/alter/test_31[.]sql'
vendor/bin/phpunit --testsuite unit --filter 'Maxwell/DDLIntegrationTest/testPKs'
```

Canal 和 Maxwell 的 DDL 输入和预期结果已随仓库提供。`composer test:unit` 默认运行全部离线用例，不需要上游仓库、Java 或 MySQL。用例名中的 `[拒绝]` 和 `[混合]` 表示包含预期抛出异常的输入。用例通过只表示行为符合记录的预期。覆盖范围、版本及已知差异见 [测试资源说明](tests/fixtures/README.md)。

集成测试需要隔离的 MySQL 实例。复制测试在 `cdc_test` 库创建随机表，分别关闭、开启协议压缩，通过 Performance Schema 核对实际协商状态。DDL 测试为每组用例创建独立随机库，逐条比对列、索引、存储引擎和排序规则。测试结束后删除对应的表和库。实例需要支持 zlib、开启 Performance Schema，测试期间应避免其他写入和复制客户端。

```sh
export CDC_TEST_PASSWORD="$(openssl rand -hex 16)"
docker run --rm -d --name mysql-cdc-test -p 127.0.0.1:13316:3306 \
  -e MYSQL_ROOT_PASSWORD="$CDC_TEST_PASSWORD" -e MYSQL_DATABASE=cdc_test \
  mysql:8.4 --server-id=15
# 等待容器内 MySQL 就绪后执行
CDC_TEST_PORT=13316 composer test:integration
# 可选，使用该容器的 CA 校验证书
ca_dir="$(mktemp -d)"
docker cp mysql-cdc-test:/var/lib/mysql/ca.pem "$ca_dir/ca.pem"
CDC_TEST_PORT=13316 CDC_TEST_CA_FILE="$ca_dir/ca.pem" composer test:integration
unlink "$ca_dir/ca.pem"
rmdir "$ca_dir"
docker stop mysql-cdc-test
unset CDC_TEST_PASSWORD
```
