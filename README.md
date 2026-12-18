# easyswoole/mysql-cdc

基于 Swoole 协程读取 MySQL binlog。`events()` 提供实例级原始事件，`rows()` 按日志顺序在内存中应用 DDL，返回订阅库中带历史列名的行。`subscribe()` 按事务串行回调，正常返回后将消费位点和对应表结构一起提交至 SQLite。

## 运行

在项目目录执行 `composer install`。示例需要在 Swoole 协程内运行，源库账号需要能读取目标库全部表的元数据、查看 binlog 状态并请求复制流。请为每个复制客户端分配唯一的非零 `serverId`，为每个订阅指定独立、持久化的 SQLite 文件。

```php
<?php

use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\MysqlCdc\Transaction;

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
        'checkPendingXa' => false, // 可选，首次采集和 RESET 时检查源端待决 XA
        'sqlitePath' => __DIR__ . '/shop.sqlite',
    ]));

    $cdc->subscribe(static function (Transaction $transaction): void {
        foreach ($transaction->getEvents() as $event) {
            if ($event->getType() === EventType::DDL) {
                var_dump($event->getSql(), $event->getSchemaChanges());
                continue;
            }
            printf("%s.%s %s\n", $event->getDatabase(), $event->getTable(), $event->getType()->value);
            var_dump($event->getBefore(), $event->getAfter());
        }
        // 在返回之前完成下游写入。失败时抛出异常。
    });
});
```

## 事务订阅与确认

`$cdc->subscribe($callback, StartupMode::AUTO)` 持续读取复制流。一个事务只回调一次，跨表、多语句和批量写入都保留原始顺序。每行 DML 生成一个 `Event`，每条支持的库表 DDL 生成一个 `Event`。独立 DDL 在 QUERY 结束后交付。`CREATE TABLE ... SELECT` 若在事务中记录建表和写入，将等到提交边界后一起交付。其他库的事件会过滤掉，空事务只推进位点。

| 对象 | 可用数据 |
|---|---|
| `Transaction` | `getGtid()`、`isXa()`、`getXaId()`、`getPrepareGtid()`、`getXid()`、`getServerId()`、`getServerUuid()`、`getBinlogFile()`、`getStartPosition()`、`getEndPosition()`、`getTimestamp()`、`getEvents()`、`isDdl()` |
| `Event` | `getType()`、`getDatabase()`、`getTable()`、`getSchema()`、`getPrimaryKey()`、`getBefore()`、`getAfter()`、`getChangedColumns()`、`getTimestamp()`、`getSql()`、`getSchemaChanges()` |
| `SchemaChange` | `beforeDatabase`、`beforeTable`、`beforeSchema`、`afterDatabase`、`afterTable`、`afterSchema`。新增、删除时缺失的一端为 `null` |

- 业务枚举为 `EasySwoole\MysqlCdc\EventType`，值为 `INSERT`、`UPDATE`、`DELETE` 和 `DDL`。多表 DDL 用 `getSchemaChanges()` 按操作顺序读取。`getSql()` 返回日志中记录的 SQL。DML 需要写入会话开启 `binlog_rows_query_log_events`，否则返回 `null`。
- 事务起点包含 GTID 或匿名 GTID 事件，结束位置是下一读取位置。事务时间戳取结束事件。匿名事务的 `getGtid()` 为 `null`，未记录 XID 时 `getXid()` 为 `null`。`isDdl()` 表示事务包含 DDL。
- 回调内的 `getCheckpoint()` 返回 SQLite 上次成功保存的位置。回调正常返回即确认，返回 `false` 也会确认。需要在确认后退出时，可在回调内调用 `$cdc->stop()`。回调必须同步完成，不能返回生成器。回调抛出异常或 SQLite 写入失败会终止本次订阅，异常向上传递。
- 下游写入成功后、本地提交前若进程退出，重启可能重复交付。下游可用 GTID 做幂等处理。匿名事务在同一源实例和日志序列内可用源 UUID、文件名和结束位置组合识别。恢复仍按文件和位点进行。
- 整个事务的行镜像会暂存在内存中，请为大事务预留空间。订阅遇到压缩事务、局部 JSON 更新或无法确认边界的事件会停止。心跳、语句结束和未提交的行不会触发确认。

### 位点与停止

- 订阅按顺序读取、确认和保存位点。业务回调成功、表结构变化和 XA 各阶段立即写入 SQLite。普通空事务仅在内存中保留最后一笔，累计 1000 笔或首笔等待满 1 秒后，在处理事件或心跳时刷新。遇到需要立即写入的事务或真实轮转时合并提交。强杀后可能重新解析尚未保存的空事务。
- 在事务边界收到真实 `ROTATE` 时，立即保存事件体中的目标文件及位置，保留最近的事务时间和待决 XA。连接时的模拟轮转及心跳自身的位置不会写入断点。消费者离线期间若源库已清理断点文件，恢复仍会报告 `BINLOG_PURGED`。
- 在回调内调用 `$cdc->stop()` 会等回调正常返回并确认。其他协程也可调用同一实例的 `stop()`，订阅在收到下一条事件或心跳时检查请求，刷新已确认的空事务，丢弃尚未交付的部分事务。正常连接空闲时心跳间隔至多 1 秒。停止后可再次调用 `subscribe()` 续读。

### 带标签 GTID 与 XA 分布式事务

`getGtid()` 保留完整的 `UUID:序号` 或 `UUID:标签:序号`。不同标签的序号可能相同。下游去重应保留完整标识，恢复仍按文件位点读取。

```php
$cdc->subscribe(static function (Transaction $tx): void {
    if ($tx->isXa()) {
        var_dump($tx->getXaId(), $tx->getPrepareGtid(), $tx->getGtid());
    }
    foreach ($tx->getEvents() as $event) {
        // 同一套逻辑处理普通事务和已提交的 XA。
    }
});
```

`getXaId()` 返回完整分支标识，示例为 `X'00ab',X'cdff',456`，依次包含全局事务号、分支号和格式号。`getXid()` 用于 MySQL 内部的数字事务编号。`XA COMMIT ... ONE PHASE` 直接交付，`getPrepareGtid()` 为空。两阶段 XA 在最终提交时交付原始行及当时的结构，`getPrepareGtid()` 返回准备段 GTID，`getGtid()` 和文件起止位置属于提交段。匿名事务两处 GTID 均为空。

以同一源和标签的连续三段日志为例，回调串行执行，按最终提交在 binlog 中的位置排序。

| 日志 | 业务回调 | SQLite 原子提交 |
|---|---|---|
| 100，A 的 XA PREPARE | 无 | 保存 A 的待决数据，位点推进到 100 末尾 |
| 101，普通事务 B 提交 | B | 成功后只写位点和时间，保留 A |
| 102，XA COMMIT A | A | 成功后删除 A 并推进到 102 末尾 |

- 若 101 已确认后进程退出，从 101 末尾继续，A 从 `cdc_xa_transaction` 恢复。若 102 是 XA ROLLBACK，直接删除 A 并推进位点，不交付 A。即使准备段与最终决定跨文件，处理方式也相同。
- 回调执行期间不持有 SQLite 写事务。遇到死锁、锁等待超时等业务失败时，回调应抛出异常。未确认的提交段可以重读，待决记录保留。普通事务没有待决数据写入。
- 待决记录按完整 XA 标识关联，包含准备段 GTID、文件位置、行镜像、相关表结构及已记录的 SQL。纯外库分支只保留空事件列表和标识信息。应保护 SQLite 文件及其 WAL，预留足够空间。`clear()` 和 `RESET` 会一并清空待决记录。
- 如需在首次采集或重置时排除已有待决分支，设置 `$config->setCheckPendingXa(true)`。该选项默认关闭。开启后在两次位点采样之间执行 `XA RECOVER`，源账号需要 `XA_RECOVER_ADMIN` 权限。实例中任一库有待决分支或检查失败会抛出 `BootstrapException`，保留原断点。已有断点的正常续读跳过该检查。
- `$cdc->getPendingXaTransactions()` 按准备顺序只读本地待决分支，返回数组。每项包含 `xid`、`prepare_gtid`、`binlog_file`、`binlog_position`、`prepared_at`（源端准备事件的 Unix 秒）、`event_count`（订阅库行数）和 `version`，不返回行镜像。可在回调期间查询。
- XA 内的保存点语句不触发交付，行变更以 ROW 日志实际保留的镜像为准。待决数据使用版本 1 的二进制头，恢复时校验摘要及载荷结构。开发期旧格式的待决数据无法直接恢复，切换版本前应先用原版本消费完待决分支。
- 首次采集或重置应避开已有待决分支。若准备段早于起点或已丢失，遇到对应的最终决定时会报 `CheckpointError::XA_NOT_FOUND` 并停止。提交时准备段校验失败会报 `INVALID_XA`。不能用最新表结构或当前数据库里的行猜测缺失的历史数据。
- 上述提交语义只适用于 `subscribe()`。`rows()` 读取原始行镜像时还不知道最终决定，可能看到此后回滚的 XA 数据。

### SQLite 存储

`cdc_checkpoint` 保存源信息、文件位点、时间和库级元数据，`cdc_schema` 每张表一条记录。普通 DML 只更新断点。DDL 在同一个 SQLite 事务内修改受影响的表和位点，保留最近一次确认的结构。未确认的内存变化随订阅结束而丢弃。当前使用版本 4 的断点格式，开发期版本 3 的单行快照不能直接续读，读取时会报告 `INVALID_SCHEMA`。`RESET` 会放弃原起点之后的积压，仅在允许跳过时使用。

### 只读接口

```php
foreach ($cdc->events() as $event) {
    printf("%s (%d)，下一位置 %d\n", $event->type->name, $event->typeCode, $event->nextPosition);
}
```

- `initialize()` 可以单独调用，返回包含源实例 UUID、数据库名、日志文件、位置和有序列定义的 `Checkpoint`。通过 `$checkpoint->tables['orders']` 查看列定义，`$checkpoint->schemaMetadata['tables']['orders']` 查看表引擎、排序规则与索引。首次订阅不读取已有业务行。
- `events()` 从开始迭代时自动初始化。它读取整个实例的事件，包含其他库的事件、轮转、格式描述和心跳。对于 `events()`，`database` 只限定采集表结构的范围。事件的 `raw` 保留完整 binlog 事件字节，包含源端附加的校验码。交付前会检查事件长度，在 CRC32 模式下还会校验事件内容。
- 事件头的 `nextPosition` 可能为零，不能单独作为断点。`events()` 和 `rows()` 不写回消费进度，重新调用会从最近的断点重读。应用不能使用初始列定义直接映射后续 DDL 之后的行。
- 连接或读取出错时异常向上传递。结束迭代时应释放生成器以关闭复制连接。

## 按事件发生时的列名读取

在上面的协程中，可将 `events()` 循环替换为以下代码。首次迭代 `rows()` 会加载或创建断点。

```php
foreach ($cdc->rows() as $row) {
    printf("%s.%s %s\n", $row->database, $row->table, $row->event->type->name);
    var_dump($row->before, $row->after);
}
```

每次迭代返回一个 `Binlog\Data\NamedRow`。`event` 是原行事件，`schema` 是这次表映射使用的 `Schema\Table`。前后镜像用列名作键，保留 SQL NULL，未记录的列没有键。一个行事件可能产生多行。读取行时尚未等待事务提交，不能据此确认消费进度。

例如初始结构为 `(id INT, a INT, b INT)`。停机期间依次执行以下操作，恢复时即使源表已经改名，仍按原顺序重放。

| 操作 | 读取结果 |
|---|---|
| `INSERT INTO t VALUES (1, 10, 20)` | `after` 为 `['id' => 1, 'a' => 10, 'b' => 20]` |
| `ALTER TABLE t MODIFY b INT AFTER id` | 更新内存中的列顺序，不产生行 |
| `UPDATE t SET a = 11 WHERE id = 1` | `after` 为 `['id' => 1, 'b' => 20, 'a' => 11]` |
| `RENAME TABLE t TO archived` | 后续使用新表名，已返回行保留原表结构 |

- `Binlog\SchemaDecoder` 每次从同一断点的 `SchemaRepository::fromCheckpoint()` 开始，按文件的格式描述、QUERY 的 SQL_MODE 和默认库解释 DDL。限定库名优先，其他库的行不会返回。每次 TABLE_MAP 绑定当时的结构，轮转时清除表 ID 映射并保留已演进的结构。离线调用 `(new SchemaDecoder($checkpoint))->decode($events)` 需要传入从断点开始的完整事件序列。
- 日志必须保留从断点起的所有相关变更。非 ASCII 的 DDL 需要 UTF-8 客户端字符集。缺失历史表、映射不一致、无法解析相关表结构、跨订阅边界迁表、局部 JSON 更新或压缩事务等情况会抛出 `BinlogException`。表结构异常包含日志文件、事件类型和下一位置。DDL 在解析成功后才按库筛选，无法判定归属时也会停止。
- `rows()` 仅返回行镜像。`TRUNCATE`、分区操作等 DDL 不会合成逐行删除。结束后丢弃内存变化，重启从 SQLite 保存的原位点及结构重新演进，不会查询当前表来补历史列名。

## Binlog 事件解码

`$event->type` 是 `Binlog\EventType` 枚举，`typeCode` 保留原始数字。按枚举分支读取 `$event->data`。`raw` 从 19 字节公共头开始，不含复制包的 OK 字节。`checksum` 是 `Binlog\Checksum` 枚举。

| 事件类型 | 已解码内容 |
|---|---|
| `FORMAT_DESCRIPTION` | binlog 版本、源端版本、创建时间、公共头长度和各事件的固定头长度 |
| `ROTATE`、`HEARTBEAT` | 文件名 `file`。轮转还包含目标文件的 `position`，与公共头的 `nextPosition` 分开 |
| `QUERY` | 线程 ID、执行时间、错误码、默认库、SQL 原始字节、状态变量、SQL 模式位掩码、字符集和排序规则编号、DDL XID |
| `GTID`、`GTID_TAGGED`、`ANONYMOUS_GTID`、`XID` | GTID 标志、SID、GNO、可选的 `tag`、逻辑时钟及原始扩展字节，或事务提交编号 `xid`。恢复仍使用文件名和位置 |
| `XA_PREPARE` | `onePhase` 标志及规范化的 `xaId` |
| `TABLE_MAP` | 表 ID、库表名、列数、列类型字节、列元数据、可空位图和可选元数据 |
| `ROWS_QUERY` | 行事件对应的原始 SQL，取决于写入会话是否开启了记录 |
| `WRITE_ROWS`、`UPDATE_ROWS`、`DELETE_ROWS` | v2 行事件的表 ID、标志、额外数据、列数、列位图和原始 `rowBytes`。UPDATE 另含 `afterBitmap` |

`STOP` 无事件体。尚未解析的类型（如 `PREVIOUS_GTIDS`）保留头部和原始数据，`data` 为空。未知类型对应 `EventType::UNKNOWN`。不能凭 `data === null` 判断事件可跳过。校验失败、已支持的头部布局不匹配或无法识别 QUERY 状态变量时抛出 `Exception\BinlogException`。

离线测试时，每条流单独创建一个解码器，按顺序传入完整事件。首个模拟轮转事件使用复制会话的校验算法，后续算法由各文件的格式描述决定。

```php
use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;

$decoder = new EventDecoder(Checksum::CRC32);
foreach (file('tests/fixtures/binlog/mysql80-crc32.hex', FILE_IGNORE_NEW_LINES) as $hex) {
    $event = $decoder->decode(hex2bin($hex));
    echo $event->type->name, PHP_EOL;
}
```

## 行事件与字段值

每次收到 `TABLE_MAP` 时创建一个 `RowDecoder`。它只展开一次列元数据，`decode()` 按行生成 `RowChange`。下面的离线样本仅包含一张表的三对表映射和行事件，可在项目根目录运行。

```php
<?php

use EasySwoole\MysqlCdc\Binlog\{Checksum, EventDecoder, EventType, RowDecoder};

require __DIR__ . '/vendor/autoload.php';

$decoder = new EventDecoder(Checksum::CRC32);
foreach (file('tests/fixtures/binlog/fields80-minimal.hex', FILE_IGNORE_NEW_LINES) as $hex) {
    $event = $decoder->decode(hex2bin($hex));
    if ($event->type === EventType::TABLE_MAP) {
        $rows = new RowDecoder($event->data);
        continue;
    }
    foreach ($rows->decode($event) as $row) {
        // 样本的第 3 列为 INT UNSIGNED，更新时由 4000000000 改为 2。
        var_dump($row->before[2] ?? null, $row->after[2] ?? null);
    }
}
```

`before` 和 `after` 分别是修改前后的行，INSERT 的 `before` 和 DELETE 的 `after` 为 `null`。数组键是从 0 开始的列序号。对于非空镜像，用 `array_key_exists($i, $image)` 区分缺列和 SQL NULL。未出现在位图中的列没有对应的键，出现且为 SQL NULL 的列保留键和值 `null`。

| MySQL 字段 | PHP 值 |
|---|---|
| 整数、YEAR、BIT | `int`，超过 PHP 整数上限时为十进制字符串 |
| DECIMAL | 保留小数位和末尾零的字符串 |
| FLOAT、DOUBLE | `float` |
| DATE、DATETIME、TIME、TIMESTAMP | 保留零日期和声明精度的字符串。TIMESTAMP 使用 UTC |
| 字符、文本及二进制 | 原始字节串，不自动转码。BINARY 补齐尾部零 |
| ENUM、SET | 有成员定义时为成员名或逗号分隔的成员名，否则为编号或位掩码。位掩码溢出时为十进制字符串 |
| JSON | JSON 文本，保留大整数和定点数。JSON null 是字符串 `'null'` |
| 空间类型 | 含 SRID 和 WKB 的原始字节串 |

使用 `$cdc->events()` 时，一条语句可能涉及多张表。按 `tableId` 保存和替换解码器，在语句结束（行事件 `flags & 1`）、轮转或重开流时清空映射。只将对应的 v2 `WRITE_ROWS`、`UPDATE_ROWS`、`DELETE_ROWS` 交给解码器。目前不解码局部 JSON 更新、压缩事务或旧版行事件。

如果已知事件位点的 `Schema\Table`，可用 `new RowDecoder($map, $table)` 补充符号和成员定义。`binlog_row_metadata=FULL` 时可直接读取 ENUM、SET 成员。解码器会检查可见的列数、类型、整数符号等信息，缺少整数符号且无法从表结构确定时抛出 `BinlogException`。`MINIMAL` 下无法识别同类型列的重排，请勿用当前表结构解释历史事件。

## 启动和恢复

`initialize()`、`events()`、`rows()` 和 `subscribe()` 都接受 `EasySwoole\MysqlCdc\StartupMode`，默认使用 `AUTO`。只读事件时可以直接迭代 `events()`。

| 模式 | 无断点 | 断点有效 | 日志缺失、源端变化或快照无效 |
|---|---|---|---|
| `AUTO` | 从源端当前位点首次采集 | 续读 | 抛出异常 |
| `RESUME` | 抛出异常 | 续读 | 抛出异常 |
| `RESET` | 从源端当前位点首次采集 | 重新采集 | 重新采集 |

常驻进程可先单独执行一次 `$cdc->initialize()` 建立订阅，后续启动使用 `$cdc->subscribe($callback, StartupMode::RESUME)`。这样即使 SQLite 文件意外丢失，也会停止并报告 `CheckpointError::NOT_FOUND`。

- `$cdc->getCheckpoint()` 只读本地已提交的断点，没有断点时返回 `null`。`createdAt`、`updatedAt` 为 Unix 秒。`eventTimestamp` 初始为空，确认后为最近确认的事务结束事件时间。
- `$cdc->initialize(StartupMode::RESET)` 会跳过原断点至新起点之间的事件。仅在确认可以放弃积压数据时单次调用。采集并校验成功后用一个 SQLite 事务替换原断点。采集或写入失败保留原断点。重置不能修复损坏的 SQLite 文件。
- `$cdc->clear()` 无需连接 MySQL，删除当前订阅的位点和结构，保留数据库及表定义。可重复调用。下次 `AUTO` 启动会从当时的源端位点重新采集。
- `Exception\CheckpointException` 的 `reason` 属性是 `CheckpointError` 枚举。例如 `BINLOG_PURGED` 表示找不到断点日志，`INVALID_SCHEMA` 表示结构无效，`STORAGE_ERROR` 表示本地存储操作失败。源库连接或启动条件检查失败会抛出 `Exception\BootstrapException`。

### 防止重复启动

每个订阅使用固定的本机 SQLite 路径，启用 WAL，目录需允许创建辅助文件。`subscribe()` 运行期间、`events()` 和 `rows()` 迭代期间均独占 `<sqlitePath>.lock`。同一实例、其他协程或独立进程并发启动同一订阅、初始化或清空时，会抛出 `Exception\SubscriptionLockedException`。此时仍能通过 `getCheckpoint()` 查询断点。独立订阅请分别配置 `sqlitePath` 和 `serverId`。

在自定义进程启动后再开始迭代。若保留了生成器变量，提前退出循环后应在 `finally` 中 `unset($stream)` 并释放其他引用。最后一个持锁文件描述符关闭后，其他进程就能接管。不要删除 `.lock` 文件，也不要在持锁期间派生继承该句柄的子进程。

该锁只防止同机并发消费。进程被强杀后，重新启动仍会从 SQLite 保存的位点重读，已经读过的事件可能再次出现。

## 内存表结构与 DDL

订阅根据 DDL 实际涉及的库表判断范围。可明确判定为外库的 DDL 会过滤掉。涉及订阅库的非 ASCII DDL 需要 UTF-8 客户端字符集。无法可靠判断库名时停止消费。从外库复制结构到订阅库的 `CREATE TABLE ... LIKE` 缺少源表的历史结构，也会停止消费。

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
2. `SchemaRepository::applyStatement($database, $statement)` 结合当前结构应用声明。同一份声明可在不同的库上使用。`SchemaApplier` 先解析库表名称，`TableEditor` 再处理表选项、列定义和列位置。每个原列在同一条语句内保持独立身份。`IndexResolver` 确定索引名称、算法和键标记，`IndexBinder` 按最终列映射重建索引成员和前缀。
3. 仓库在整条语句成功后发布新表。`Table::columns()` 和 `indexes()` 返回结构化对象。`getColumns()`、`getIndexes()`、`snapshot()` 和 `load()` 使用数组读写结构。`Table::$engine` 为大写引擎名，`Index::$kind` 为实际生效的索引类型。

同一条 `ALTER TABLE` 中多次 `RENAME TO` 只采用最后一个目标，中间名称可以已被占用。独立的 `RENAME TABLE` 按声明顺序逐对改名。移动列时若 `AFTER` 引用了自身，仓库抛出 `SchemaException` 并保留原表。

`MEMORY` 表的普通索引默认使用 `HASH`，InnoDB 和 MyISAM 默认使用 `BTREE`。切换引擎时，默认索引跟随新引擎，显式指定的 `USING BTREE` 则保留。快照中 `type` 可为 `HASH`、`FULLTEXT` 或 `SPATIAL`，`BTREE` 省略该字段。引擎接受的显式 BTREE 或 HASH 声明会记录 `explicitAlgorithm=true`。

### 快照与字段类型

`SnapshotCodec` 在内存中完成数据字典导入和快照导出。`load()` 要求快照包含库和表的默认排序规则、每张表的索引定义。无索引时使用空数组。加载失败时仓库保留原有结构。

`ColumnTypeEnum` 提供字段类型分类。例如 `$column->columnType->base->isTemporal()` 包含 `DATE` 和 `YEAR`，`hasFractionalSeconds()` 只匹配 `TIME`、`DATETIME` 和 `TIMESTAMP`。

### 错误位置

`SchemaException::$sqlOffset` 从 0 开始，单位为字节。解析 DDL 时，括号、子句和版本注释内的偏移都相对于原始 SQL。解析字典中的类型时，偏移相对于 `COLUMN_TYPE` 文本。缺失后续内容时可指向输入末尾。无法可靠定位的结构错误返回 `null`。异常消息不包含额外的偏移后缀。

### 适用范围

- `apply($database, $sql, ?int $serverVersion = null, string $sqlMode = '')` 每次接收一条源端执行成功的语句。多子句 ALTER、跨库改名均在整条语句成功后发布。遇到 `SchemaException` 时应停止消费并保留已确认的断点。
- 支持库表创建、改名、删除、LIKE、TRUNCATE、增删改列和同一条 ALTER 交换列名。用有序列、索引成员和前缀长度维护解码信息。识别分区定义及维护、表选项、字符集转换、空间类型、不可见列、常见生成列表达式、函数索引和外键辅助索引。
- 遇到 `/*!80023 INVISIBLE */` 这类版本条件，须传入源端的数字版本，如 MySQL 8.4.13 对应 `80413`。不提供版本时遇到条件注释会抛出异常。`sqlMode` 使用事件发生时的会话值，处理 `ANSI_QUOTES`、`NO_BACKSLASH_ESCAPES` 和 `REAL_AS_FLOAT`。参数只影响当前语句。
- `SchemaRepository::fromCheckpoint($checkpoint)` 自动读取 `$checkpoint->lowerCaseTableNames`。模式 0 区分大小写，模式 1 按 MySQL 8 的规则将库表名转为小写，模式 2 尚未支持，恢复结构时会抛出 `SchemaException`。
- 建表未指定引擎或快照缺少 `engine` 时按 `INNODB` 处理。导入非 InnoDB 表时需提供实际引擎。仅有 `STATISTICS.INDEX_TYPE` 无法区分默认算法与显式指定的同名算法。
- 空仓库未指定库排序规则时采用 `utf8mb4_0900_ai_ci`。从断点启动时使用采集的库和表默认排序规则。对本地解析时推导出的外键隐式索引，快照会保存其来源。初始快照无法判断存量索引是否曾由外键隐式创建。
- 生成列保留虚拟或存储属性。常见算术、字符串和 JSON 表达式可规范化。对于超出格式化范围的表达式，保留括号内的 SQL 文本并将 `attributes->expressionNormalized` 设为 `false`，快照用表级 `rawExpressions` 记录对应列名。函数索引的表达式位置以 `null` 保留。解析器不保存默认值内容、检查约束表达式、索引方向或分区边界。涉及 SJIS 等字符集的十六进制枚举成员需要 `ext-iconv`，无法转换时会拒绝该语句。
- 原始 `CREATE TABLE ... SELECT` 缺少结果列定义时拒绝应用。可处理 ROW 日志中带完整列定义、结尾为 `START TRANSACTION` 的建表事件。清空、交换、删除分区可能改变行数据，结构仓库只负责结构变化。请勿用它校验任意 SQL 的合法性。
- `snapshot()` 只导出内存状态。运行 `apply()` 不会修改 SQLite 或确认消费位点，`rows()` 重放的结构变化也不会单独持久化。

## 网络协议压缩

将 `compress` 设为 `true`，或调用 `$config->setCompress(true)`。启动查询和 binlog 复制连接都会通过 mysqli 请求 zlib 压缩，可以同时启用 TLS。实际启用情况取决于服务端协商结果。服务端没有提供 zlib 能力且允许未压缩连接时，会使用未压缩连接。

网络压缩只影响传输。当前仍要求源库关闭 binlog 事务压缩（`binlog_transaction_compression=OFF`）。

## 启动条件和限制

首次启动会在读取表结构前后比较 binlog 文件名和位置。期间发生任何已记录的写入或轮转都会导致初始化失败，不保存该次快照。建议选择低写入时段首次启动。必须保证所有相关 DDL 都写入 binlog。订阅账号需要能看到目标库全部列，并可执行 `SHOW CREATE TABLE`。

首次采集通过 `information_schema` 读取存储引擎及索引类型，对每张有索引的表额外执行一次 `SHOW CREATE TABLE`，按服务器给出的顺序保存索引并识别显式算法。采集连接单独启用 `sql_quote_show_create` 并清空会话 `sql_mode`，确保建表语句的引号与转义规则一致。

重启后直接加载 SQLite 中与断点对应的表结构，检查源实例、数据库、已记录的 `lower_case_table_names`、日志文件及位置范围。源库缺失对应 binlog 文件时，`AUTO` 和 `RESUME` 均停止并报告异常。

已在 MySQL 8.0.46 和 8.4.13 验证。MySQL 8.0 使用 `SHOW MASTER STATUS`，8.4 使用 `SHOW BINARY LOG STATUS`。实例需提供 `binlog_transaction_compression` 等变量。启动时检查全局 ROW、FULL 行镜像、空行值选项及关闭事务压缩。写入连接的会话设置可能不同。

复制适配类依赖 `easyswoole/mysqli ^5.1.11` 的内部协议类，5.1.11 修复了压缩复制流跨多次刷新时的包序号误报。升级 mysqli 后应重跑集成测试。

## 测试

通过 `composer install` 安装开发依赖后，使用 PHPUnit 10.5 运行测试。默认执行两个测试套件。未设置 `CDC_TEST_PORT` 时，PHPUnit 会跳过集成测试。

```sh
composer test
composer test:unit
# 离线检查事件解码和真实复制流重放
vendor/bin/phpunit --testsuite unit --filter 'EventTest|BinlogStreamTest'
# 离线验证字段值、空值位图和异常输入
vendor/bin/phpunit tests/Unit/RowDecoderTest.php
# 离线重放带标签 GTID、单阶段 XA、两阶段 XA 和损坏的准备段
vendor/bin/phpunit tests/Unit/XaTest.php
# 离线验证事务边界、GTID、回滚和原子断点
vendor/bin/phpunit tests/Unit/TransactionTest.php
# 离线验证 DDL 顺序、跨库范围、表映射和历史列名
vendor/bin/phpunit tests/Unit/SchemaDecoderTest.php
# 只运行内存表结构的离线测试
vendor/bin/phpunit --testsuite unit --group ddl

# 单独检查仓库恢复、大小写规则和失败回滚，无需 SQLite 数据文件
vendor/bin/phpunit tests/Unit/Schema/SchemaRepositoryTest.php
# 检查列与索引变更
vendor/bin/phpunit tests/Unit/Schema --filter 'TableEvolutionTest|IndexResolverTest'
# 逐步重放本地 DDL 并核对固定预期
vendor/bin/phpunit tests/Unit/Schema/DdlRegressionTest.php --filter '本地/'

# 验证复制流、跨表事务中断重读及建表后多次改列，需指定隔离实例
vendor/bin/phpunit tests/Integration/ReplicationTest.php
# 在隔离实例逐组写入字段，核对插入、更新和删除的行镜像
vendor/bin/phpunit tests/Integration/RowDecoderTest.php
# 在隔离实例验证 XA 交错提交、回滚、死锁和强杀重启
vendor/bin/phpunit tests/Integration/XaTest.php
# 在隔离实例验证订阅确认、SQLite 故障和回调期间强杀进程
vendor/bin/phpunit tests/Integration/SubscribeTest.php
# 在隔离实例验证停机改表、日志轮转、中断重读和跨库迁表停止
vendor/bin/phpunit tests/Integration/SchemaDecoderTest.php
# 只运行结构对照，连接下方说明中的隔离 MySQL
vendor/bin/phpunit --testsuite integration --group ddl
# 单独验证首次采集、SQLite 重载和改表后的索引类型
vendor/bin/phpunit tests/Integration/BootstrapTest.php
# 验证启动模式、协程和进程互斥，以及强杀后的恢复
vendor/bin/phpunit tests/Integration/StartupTest.php

# 列出所有离线 DDL 用例，含上游文件名、行号或方法名
vendor/bin/phpunit tests/Unit/Schema --list-tests
# 只跑 Canal 和 Maxwell 的回归
vendor/bin/phpunit --testsuite unit --filter 'Canal/|Maxwell/'
# 单独重跑某个文件或方法
vendor/bin/phpunit --testsuite unit --filter 'Canal/alter/test_31[.]sql'
vendor/bin/phpunit --testsuite unit --filter 'Maxwell/DDLIntegrationTest/testPKs'
```

Canal 和 Maxwell 的 DDL 输入和预期结果已随仓库提供。`composer test:unit` 默认运行全部离线用例，不需要上游仓库、Java 或 MySQL。用例名中的 `[拒绝]` 和 `[混合]` 表示包含预期抛出异常的输入。用例通过只表示行为符合记录的预期。覆盖范围、版本及已知差异见 [测试资源说明](tests/fixtures/README.md)。

集成测试需要隔离的 MySQL 实例。复制测试在 `cdc_test` 库创建随机表，测试连接需要能设置会话级 `binlog_rows_query_log_events`。XA 集成测试需要 `XA_RECOVER_ADMIN` 权限，需启用 InnoDB 死锁检测和 XA 分支分离，在 MySQL 8.4 开启 GTID 时还会设置会话标签。历史列名测试还会创建临时测试库并执行 `FLUSH BINARY LOGS` 轮转日志。测试分别关闭、开启协议压缩，通过 Performance Schema 核对实际协商状态。DDL 测试为每组用例创建独立随机库，逐条比对列、索引、存储引擎和排序规则。测试结束后删除对应的表和库。实例需要支持 zlib、开启 Performance Schema，测试期间应避免其他写入和复制客户端。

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
