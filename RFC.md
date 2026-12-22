# RFC 001　MySQL 增量订阅与故障恢复验收

**状态为开发草案。** 本文约定支持范围、验收输入、预期结果和待决事项。模块分工、状态转换和实现取舍见 [design.md](design.md)。已有实测只代表记录当时的工作区。

[支持范围](#scope) · [启动与清空](#startup) · [DDL 解析边界](#ddl-scope) · [字段值](#values) · [改表与分区](#ddl-examples) · [回滚交付](#rollback) · [逆向事件与 SQL 提案](#sql-replay) · [逆向与 SQL 验收](#sql-cases) · [故障定位](#diagnosis) · [场景矩阵](#scenarios) · [新增验收](#review-cases) · [验证进度](#verification) · [实测记录](#baseline) · [规模验证](#capacity) · [待决问题](#open)

**阅读约定**　示例中的 P0、P1 等代表同一段日志中可恢复的文件和下一读取位置。除非另有说明，各例独立，订阅库为 `shop`，表使用 InnoDB，行镜像为 FULL。每个示例给出应断言的结果。第 3 节的预期是验收标准，当前实现与验证进度见[状态表](#verification)。已执行的测试单列在第 4 节。

<a id="scope"></a>

## 1. 对调用方的约定

**验收目标**　同一订阅从最后确认的文件位置恢复后，按 binlog 中最终结束段的顺序交付订阅库事务。每行的列名、列序和值都对应事件发生时的结构。无法证明数据或结构连续时，停止并保留最后可恢复的状态。

| 项目 | 当前范围 | 使用边界 |
|---|---|---|
| 环境 | MySQL 8.0、8.4，PHP ≥ 8.1、Swoole ≥ 5.1、PDO SQLite，依赖见 [composer.json](composer.json) | 已运行的具体组合见第 4 节，未覆盖所有小版本 |
| 复制 | ROW，CRC32 或 NONE，允许网络 zlib 和 TLS | 关闭 binlog 事务压缩，`binlog_row_value_options=''`。写入端会话设置也会影响日志 |
| 表映射 | `binlog_row_metadata=MINIMAL` 或 `FULL` | 前者依赖连续的历史结构。后者额外核对日志提供的列名和成员 |
| 行数据 | 默认要求 `binlog_row_image=FULL`，订阅还检查实际镜像 | 显式允许部分镜像后缺列仍缺失，不能据此还原完整的旧行 |
| 结构 | 支持库表创建、删除、改名、增删改列、重排及索引演进 | 相关 DDL 必须记入日志，非 ASCII DDL 须使用 UTF-8 写入会话。跨订阅库迁表或缺少历史源表的 LIKE 停止 |
| 事务 | 匿名、普通和带标签 GTID，普通事务、单阶段和两阶段 XA | 以文件和下一读取位置恢复。GTID 可用于下游去重。没有 GTID 集合自动定位或跨源自动切换 |
| 消费 | 一个本地 SQLite 路径同时一个消费者，独立订阅可并行 | 只交付首次采集起点以后的增量。无存量数据搬迁、任意历史回退或跨机选主 |

### 责任边界

- 开发阶段只维护当前实现和当前存储格式。接口、内部逻辑及持久化格式允许直接调整，无需保留旧调用路径、兼容读取或数据迁移。恢复仍须按断点对应的历史表结构解码。
- 调用方按公开 API 和参数类型使用组件，为每个订阅配置独立的持久化路径和复制客户端 ID。一次只运行一个消费入口。调用顺序错误、直接组合内部类、手工修改 SQLite 的结果不在兼容保证内。配置入口拒绝类型错误，不猜测配置值。
- 业务回调必须同步完成。调用方负责下游的事务、去重、重试和异步任务生命周期。CDC 忽略返回值，不执行返回的生成器，也不等待其他协程。回调抛出异常时本笔不确认。
- CDC 负责排他消费、校验源端历史与事件边界、按历史结构解码，并原子确认位点、结构与待决 XA。以下损坏样本用于验证故障发生后能否安全停止，组件不修补损坏的数据。

<a id="ddl-scope"></a>

### DDL 解析器的职责边界

**组件的输入来自 MySQL binlog，DDL 解析器无需承担完整的 SQL 合法性检查职责。** 以源端实际写入 QUERY 事件的语句、默认库、版本和 SQL_MODE 为准。解析器负责识别受影响的对象、按顺序演进历史表结构，并保留影响下游数据的 DDL。单独调用 `SchemaRepository` 时也沿用这一输入前提。

| 输入 | 验收要求 |
|---|---|
| `ALTER TABLE shop.orders EXCHANGE PARTITION p0 WITH TABLE shop.staging` | 按 [S26](#review-cases) 判断双方归属。即使列定义不变，也要交付交换双方及分区名 |
| 手工拼接的 `ALTER TABLE t RENAME TO t2, EXCHANGE PARTITION p0 WITH TABLE u` | 属于源端不允许的混合语法。无需为它增加专门校验，不要求解析器接受或拒绝，也不计入支持率 |
| 源端已记录的语句，但 CDC 无法判定是否影响订阅数据、结构或事务边界 | 目标行为见 [S35](#query-cases)。在无法判定处停止，保留上次确认的位点、表结构和待决 XA。不得将其当作无关事件确认 |

[MySQL 分区交换规则](https://dev.mysql.com/doc/refman/8.4/en/partitioning-management-exchange.html) 限制与其他 ALTER 操作组合。此边界不影响合法的多子句 ALTER，也不放宽对事件完整性、QUERY 错误码、历史结构和事务边界的检查。

<a id="startup"></a>

### 启动和清空

`events()`、`rows()` 和 `subscribe()` 共用日志连续性要求。校验历史前缀后，每个普通物理事件都必须紧接上个已验证位置。遇到断档、回退或缺少轮转依据时抛 `HISTORY_MISMATCH`。错误位置及其后续事件不能交付或确认。已返回的原始事件和行无法撤回。验收见 [S40、S41](#continuity)。

`initialize()`、`subscribe($callback)`、`events()`、`rows()` 的启动模式只有 `StartupMode::AUTO`（默认）和 `StartupMode::RESUME`。可直接调用 `subscribe($callback)`。需要单独建立或检查起点时调用 `initialize()`，它返回 `Checkpoint` 并释放订阅锁。`events()` 和 `rows()` 开始迭代时才启动，读取期间不确认进度。

| 操作 | 无断点 | 断点有效 | 断点无效或日志不连续 |
|---|---|---|---|
| `AUTO` | 采集起点 | 续读 | 停止，保留原状态 |
| `RESUME` | `NOT_FOUND` | 续读 | 停止，保留原状态 |
| `reset(): Checkpoint` | 采集起点 | 重新采集 | 新采集成功后原子重建当前格式 |
| `clear(): void` | 无操作 | 清空本地订阅 | 无需解析旧快照，SQLite 文件本身须可写可用 |

**严格续读。** 整个 SQLite 文件遗失时，AUTO 会重新采集。需要把这种情况视为故障的常驻进程，应在首次部署时独立初始化，以后只用 RESUME。

```php
// 首次部署
$cdc->initialize();

// 每次启动消费进程
$cdc->subscribe($callback, StartupMode::RESUME);
```

**主动放弃进度。** `reset()` 独立连接源端采集新起点，成功后返回新断点并释放锁。`clear()` 只清空本地订阅，保留 SQLite 文件和锁文件。两者都丢弃本地待决 XA，无需强制参数或二次确认。重置会跳过旧断点到新起点的积压。调用方自行决定是否允许放弃这些数据。源端待决检查另见下方开关。

**采集窗口示例**　读取结构前 P0 为 `binlog.000007:1200`。采集期间先插入 id=1、金额=37，再更新金额为 38，两个事务结束位置分别为 1500 和 1800。采集后 P1 为 1800。位置为示意值，验收时从日志读取真实边界。

- 仅有这两笔普通行事务时，初始断点为 1200。回调依次收到 INSERT 金额 37、UPDATE 金额从 37 变为 38。第一笔确认后强杀，再启动只交付 UPDATE。
- 若采集期间还出现 ALTER 或轮转，此次采集失败。首次 AUTO 不留下新快照，`reset()` 不替换原断点、结构或待决 XA。
- 若本地文件完全丢失，RESUME 报 `NOT_FOUND`。若文件还在但源端已清理 binlog.000007，AUTO 和 RESUME 均报 `BINLOG_PURGED`。两种情况都不能当作已追平。

[Config](src/Config.php) 的三个行为开关默认均为 `false`。

| 开关 | 开启后的行为 | 不覆盖的情形 |
|---|---|---|
| `setCheckPendingXa(true)` | 首次采集或重置时执行实例级 XA RECOVER。有待决分支或检查失败则拒绝采集 | 需要 XA_RECOVER_ADMIN。已有断点续读不做该检查，无法替代本地待决记录 |
| `setCheckCascadingForeignKeys(true)` | 首次采集或重置时拒绝目标库已有的 CASCADE、SET NULL 外键 | 不监控后续新增外键，不补造缺失的级联行事件 |
| `setAllowPartialRowImages(true)` | 允许订阅交付部分列，缺列没有键，SQL NULL 有键且值为 null | 不支持局部 JSON 更新，不填补缺失值 |

<a id="values"></a>

### 具名行的 PHP 类型和时区

以下断言适用于 `rows()` 的具名行及 `subscribe()` 的 DML 事件。整数示例按 64 位 PHP 给出。断言同时检查类型和值，避免 PHP 宽松比较掩盖精度丢失。参考 [离线字段用例](tests/Unit/RowDecoderTest.php) 和 [真实写入用例](tests/Integration/RowDecoderTest.php)。

| MySQL 输入 | 期望 PHP 值 | 关键条件 |
|---|---|---|
| `INT UNSIGNED` 写入 4000000000，`YEAR` 写入 2024 | `4000000000`、`2024` | 均为 int，整数符号取自日志或历史结构 |
| `BIGINT UNSIGNED` 或 `BIT(64)` | `9223372036854775807` 为 int，`'9223372036854775808'` 和 `'18446744073709551615'` 为 string | 超过 PHP_INT_MAX 时返回十进制文本 |
| `DECIMAL(12,4)` 写入 12.3 | `'12.3000'` | 保留列的小数位数 |
| `FLOAT`、`DOUBLE` 写入 1.5 | `1.5` | float，其他小数按相应浮点精度比较 |
| `DATE`、`TIME(6)` | `'2024-02-29'`、`'-00:00:00.001000'` | 不做时区换算，保留符号与精度 |
| `ENUM('春','秋')` 选第 2 项，`SET('甲','乙','丙')` 写入丙和甲 | `'秋'`、`'甲,丙'` | 具名行按历史定义返回成员，SET 按声明顺序 |
| `VARCHAR` 或 `TEXT` 中的 é | latin1 列的 `bin2hex($value)` 为 `'e9'`，utf8mb4 列为 `'c3a9'` | 普通文本保留列编码，不承诺统一转为 UTF-8 |
| `BINARY(4)`、`VARBINARY(4)`、`BLOB` 分别写入 `X'00FF'` | `bin2hex()` 依次为 `'00ff0000'`、`'00ff'`、`'00ff'` | 二进制 string，定长 BINARY 按列宽补零 |
| `POINT(1,2)`，SRID 为 0 | `bin2hex()` 为 `'000000000101000000000000000000f03f0000000000000040'` | GEOMETRY 保留含 SRID 的二进制数据 |
| JSON 数组 `[1,true,null]` 或 JSON 字面量 `null` | `'[1,true,null]'` 或 `'null'` | 返回 JSON 文本，不转成 PHP 数组或 PHP null |

**时区示例**　在建表后完成初始化，再由同一个写入连接设置时区并插入一行。

```sql
CREATE TABLE shop.clock_sample (
    id INT PRIMARY KEY, ts TIMESTAMP(3), local_time DATETIME(3),
    amount DECIMAL(12,4), payload JSON, note VARCHAR(8) NULL
);
-- 在这里采集起点
SET SESSION time_zone = '+08:00';
INSERT INTO shop.clock_sample VALUES
    (7, '2025-01-01 00:15:00.123', '2025-01-01 00:15:00.123', 12.3, 'null', NULL);
```

期望一次业务回调，含 1 个 INSERT 事件，`getBefore() === null`，`getAfter()` 严格等于下面的数组。TIMESTAMP 跨到前一天的 UTC 时间，DATETIME 保留录入时间。修改 PHP 默认时区后重放，结果应相同。

```php
[
    'id' => 7,
    'ts' => '2024-12-31 16:15:00.123',
    'local_time' => '2025-01-01 00:15:00.123',
    'amount' => '12.3000',
    'payload' => 'null',
    'note' => null,
]
```

**缺列示例**　先把 note 更新为 `'old'`，确认到 P0。写入连接改用 MINIMAL 行镜像，执行 `UPDATE shop.clock_sample SET note = NULL WHERE id = 7`。默认模式应抛 `BinlogException`，零回调，断点仍为 P0。允许部分镜像后从 P0 重试，预期如下。

```php
$event->getBefore() === ['id' => 7];
$event->getAfter() === ['note' => null];
$event->getChangedColumns() === ['note'];
array_key_exists('note', $event->getAfter()) === true;
array_key_exists('payload', $event->getAfter()) === false;
$event->isBeforeImageComplete() === false;
$event->isAfterImageComplete() === false;
```

<a id="ddl-examples"></a>

### DDL 对下游数据的影响

`subscribe()` 提供 DDL 事件和 SQL，`rows()` 只提供行。**不能靠逐行 DELETE 或 INSERT 同步清表、删除分区或分区交换。** 表结构前后相同也要处理 DDL。下游无法完成同步时应抛异常。直接返回会允许消费位点越过此次操作。

**停机改表示例**　在 P0 保存 `shop.t(id INT PRIMARY KEY, a INT, b INT)`。停订期间依次执行以下 SQL，每条语句独立提交。

```sql
INSERT INTO shop.t VALUES (1, 10, 20);
ALTER TABLE shop.t MODIFY b INT AFTER id;
UPDATE shop.t SET b = 21 WHERE id = 1;
ALTER TABLE shop.t RENAME COLUMN a TO amount;
INSERT INTO shop.t VALUES (2, 30, 40);
```

| 成功确认后 | 本次回调应观察到的内容 | SQLite 保存的列序 |
|---|---|---|
| P1 | INSERT 后镜像 `['id'=>1, 'a'=>10, 'b'=>20]` | id, a, b |
| P2 | DDL 将 b 移到 id 后 | id, b, a |
| P3 | UPDATE 前镜像 `['id'=>1, 'b'=>20, 'a'=>10]`，后镜像仅 b 改为 21 | id, b, a |
| P4 | DDL 将 a 改名为 amount | id, b, amount |
| P5 | INSERT 后镜像 `['id'=>2, 'b'=>30, 'amount'=>40]` | id, b, amount |

若 P2 的回调抛异常，重启时先读到 P1 和旧列序，再交付 P2，随后才交付 P3。若 P2 已确认，重启首笔业务回调是 P3。两种路径都不能将 P3 的 a 读作 amount。

**分区示例**　下面准备两张表。每个验收分支都从这份初始数据和断点 P0 单独开始。只在可丢弃的隔离库准备数据。表内已有行不属于首次订阅的增量。

```sql
CREATE TABLE shop.orders (id INT PRIMARY KEY) ENGINE=InnoDB
    PARTITION BY RANGE (id) (
        PARTITION p0 VALUES LESS THAN (100),
        PARTITION p1 VALUES LESS THAN MAXVALUE
    );
CREATE TABLE shop.staging (id INT PRIMARY KEY) ENGINE=InnoDB;
INSERT INTO shop.orders VALUES (1), (2), (101);
INSERT INTO shop.staging VALUES (7), (8);
```

| 单独执行的 SQL | 源端期望状态，主键按升序排列 | 下游需要识别的操作 |
|---|---|---|
| `TRUNCATE TABLE shop.orders` | orders 为空，表和分区仍存在 | 清空整表 |
| `ALTER TABLE shop.orders TRUNCATE PARTITION p0` | orders 仅有 101，p0 仍存在 | 只清空 p0 |
| `ALTER TABLE shop.orders DROP PARTITION p0` | orders 仅有 101，p0 不再存在 | 删除 p0 及其数据 |
| `ALTER TABLE shop.orders EXCHANGE PARTITION p0 WITH TABLE shop.staging` | orders 为 7、8、101，staging 为 1、2 | 交换 p0 和 staging 的数据，双方均受影响 |
| `DROP TABLE shop.orders` | orders 不再存在，staging 保留 7、8 | 删除表和相应本地表定义 |
| `DROP DATABASE shop` | 库及库内两张表均不再存在 | 删除库内对象，记录库已删除 |

每个分支预期一次 DDL 回调、零条合成 DML。确认成功后位点到 P1，回调抛异常时仍为 P0。分区交换的 `getSchemaChanges()` 依次返回 orders 和 staging，两项的 `beforeDatabase` 与 `afterDatabase` 均为 shop，`partition` 分别为 `'p0'` 和 `null`。其他分区维护的具体动作可从 `getSql()` 读取。通用操作列表仍为[设计提案](design.md#ddl-impact)。

<a id="rollback"></a>

### 回滚事务的交付契约

`subscribe()` 对有订阅库事件且已知最终结果的事务统一回调，**不设回滚过滤开关**。调用方自行决定哪些事件用于同步、审计或忽略。接口定义和调用示例见 [设计第 4 节](design.md#transaction-status)。

- `getStatus()` 返回 `TransactionStatus::COMMITTED` 或 `TransactionStatus::ROLLED_BACK`。`isCommitted()` 和 `isRolledBack()` 对同一笔已交付事务恰有一个为真。普通提交、成功的 DDL 和单阶段 XA 提交均为 COMMITTED。
- 普通回滚保留 binlog 实际记录的行。本段 XA END 后匹配同一分支的直接回滚使用当前内存行。两阶段 XA PREPARE 只暂存，独立的 COMMIT 或 ROLLBACK 恢复准备段后才交付。一次消费尝试中，每笔有订阅库事件的结束段回调一次，保留跨表、多语句的事件顺序和原始前后镜像。
- 以日志中的事务组为交付单位。客户端的一笔事务可能对应多个日志组，组件不跨组猜测合并。回滚状态不保证每行修改都已撤销。非事务表的修改可能保留，应用可依据事件发生时的 `getSchema()->engine` 决定如何处理。只同步已提交数据的应用可在回调中检查 `isRolledBack()` 后直接返回。
- 无日志记录的回滚不补造事件。普通空事务和已确认仅含外库事件的 XA 不触发业务回调。独立 XA 结束段缺失或损坏准备记录时必须停止，不能据此判定为空。`rows()` 和 `events()` 维持原有的逐行及原始事件语义。

### 如何判定交付正确

- 提交与回滚遵守相同的确认规则。主动过滤后直接返回或返回 `false` 都视为处理成功。抛异常终止本次订阅。回调中 `stop()` 后正常返回，仍确认本笔。只有本地写入成功才算确认。业务处理与本地确认之间发生中断，允许重新交付未确认事务。不得漏掉应交付的结束段或重发已确认的事务。
- 比较列序和值时保留类型，显式区分缺列、NULL、空串和二进制值。`isBeforeImageComplete()` 和 `isAfterImageComplete()` 对缺列及不适用的镜像都返回 false。UPDATE 的 `getChangedColumns()` 包含值不同及仅在后镜像出现的列，旧值缺失时无法判定等值写入。

<a id="sql-replay"></a>

### 事务逆向事件与单条 SQL（提案，尚未实现）

**先选事件顺序，再决定如何处理每个事件。** `getEvents()` 已经提供原始事件。新增的 `toBackEvents()` 负责把一笔事务转换为可用于恢复的事件列表。两个列表里的事件都可以直接交给其他下游，只有需要 MySQL 语句时才调用 `toSql()`。设计见[第 7 节](design.md#sql-design)，验收见 [S51 至 S60](#sql-cases)。

| 调用 | 返回 | 约定 |
|---|---|---|
| `Transaction::getEvents()` | `list<Event>` | 保持日志原序及原始镜像 |
| `Transaction::toBackEvents()` | `list<Event>` | 按原序的逆序返回新建的逆向事件，全部转换成功后一次返回 |
| `Event::toSql()` | `Sql` | 按当前事件生成一条 DML，DDL 仅保留原文 |
| `Sql::toPlainText()` | `string` | 按需输出与预处理等价的完整 DML，DDL 原样返回 |

例如一笔事务按 A → B → C → D 修改数据，`toBackEvents()` 依次返回 D⁻¹、C⁻¹、B⁻¹、A⁻¹。调用方直接遍历，不能再反转一次。下面的示例对一笔纯 DML 事务先生成全部语句，成功后再交给应用执行。

```php
$events = $restore ? $transaction->toBackEvents() : $transaction->getEvents();
$statements = [];
foreach ($events as $event) {
    $statements[] = $event->toSql();
}
```

#### 逆向事件

| 原事件 | 新事件 | 新 before | 新 after |
|---|---|---|---|
| INSERT | DELETE | 原 after | null |
| DELETE | INSERT | null | 原 before |
| UPDATE | UPDATE | 原 after | 原 before |
| DDL | 整笔拒绝逆向 | — | — |

- 新事件沿用原库名、表名、事件时间戳和当时的表结构，`getSql()` 为 null。原事件的来源 SQL、前后镜像和顺序保持不变。原事务的状态、GTID、XA 信息及位点不变。
- 部分镜像按操作判断。INSERT 可用已有 after 描述要删除的行。DELETE 恢复为 INSERT 时要求原 before 包含全部可写列。UPDATE 首版仅在两侧记录的列名集合相同时交换镜像，两侧都缺的列仍缺失。只在一侧出现的列可能丢失旧值或被误判为变更。列值为 SQL NULL 表示已记录。
- 任一事件缺少逆向所需的镜像，或事务含 DDL，`toBackEvents()` 抛 `EventReversalException`，指出原事件下标，不返回部分列表。`getEvents()` 仍可完整读取。逆向阶段不选择 SQL 定位键，也不编码参数。

#### 从当前事件生成 SQL

`EasySwoole\MysqlCdc\Sql` 是不可变对象。`$sql->type` 等于当前事件的 `getType()`。`$sql->sql` 是带 `?` 的单条 DML，`$sql->parameters` 是按占位符从左到右排列的 `list<int|float|string|null>`。参数已按表达式编码，可能与行内原始值不同。生成的 DML 不带结尾分号。

对同一条 DML，应用可选择预处理或直接执行纯文本。以下两段示例各自独立，`$client` 指向独立恢复库。

```php
$sql = $event->toSql();
$stmt = $client->prepare($sql->sql);
try {
    $stmt->execute($sql->parameters);
} finally {
    $stmt->close();
}
```

```php
$sql = $event->toSql();
$client->rawQuery($sql->toPlainText());
```

- INSERT 从 after 写入全部可写列，包含不可见普通列和显式自增值，排除 VIRTUAL、STORED 生成列。DELETE 用 before 定位。UPDATE 用 before 定位，按历史列序写入 after 中发生变化的可写列，显式保留未变化的自动更新时间列。
- 定位优先用完整主键，其次按历史索引顺序选第一个可用的唯一键。首版只用全部为 NOT NULL 普通列、无前缀、无表达式、before 中各值齐全且非 NULL 的键。联合键按索引列序连接。不跨镜像补键，不拼全行条件或 `LIMIT 1`。
- `toSql()` 仅检查当前事件。缺少定位键、所需字段或无法保真编码时抛 `SqlGenerationException`。逆向事件列表创建成功，不保证每条事件都能生成 SQL。应用可在第一条写入前完成整笔转换，如上例所示。
- 原始 DML 的 `getSql()` 可能为空，也可能是多行共享的来源语句。生成时只读历史结构和当前镜像。DDL 的 `toSql()` 返回原文，`type=DDL`、`parameters=[]`。原文可能依赖源会话、影响外库或隐式提交，仅供审阅。含 DDL 和行事件的事务须单独处理，避免重复写入。

#### 恢复边界

跨事务恢复由调用方保存事务边界，按 binlog 最终结束段从新到旧遍历，每笔只调用一次 `toBackEvents()` 即可。以两阶段 XA 为例，先 PREPARE 的 A 在普通事务 B 提交之后才 COMMIT，交付顺序为 B、A，恢复顺序为 A、B。不能按准备时间或 GTID 数字排序。遇到 DDL 时单独处理结构边界。

正向执行要求目标行处于变化前状态，反向要求处于变化后状态，两者都要求事件发生时的表结构。唯一键无法检测同键数据是否已被覆盖。应用负责隔离目标、检查结果、控制事务及重试。触发器、外键级联、自增计数器等副作用不在行值还原承诺内。

事件列表不包含事务控制语句。回滚状态不触发自动求逆。调用方结合 `getStatus()` 和历史引擎决定处理哪些操作。两个转换方法都不访问数据库或改变订阅状态。异常离开回调时沿用原有的未确认重试规则。

<a id="diagnosis"></a>

## 2. 从症状定位

```mermaid
flowchart LR
    A{"首次异常"} -->|启动或恢复| B{"核对起点"}
    B --> C["锁冲突 · S09"]
    B --> D["采集或重置 · S01、S11、S14、S16"]
    B --> E["文件、摘要或心跳 · S02、S07、S14、S28、S30、S40、S41"]
    A -->|字段和值| F{"核对行"}
    F --> G["列序或类型 · S03、S04、S19、S20、S29、S31、S37、S42、S44、S45、S46、S47 至 S50"]
    F --> H["缺列或 NULL · S05、S13、S31"]
    A -->|逆向事件与 SQL 提案| S["定位、参数、逆序与执行结果 · S51 至 S60"]
    A -->|回滚交付| R["状态、过滤和重试 · S21 至 S25、S34、S36"]
    A -->|QUERY| Q["对象归属与语句分类 · S26、S27、S32、S33、S35、S38"]
    A -->|交付或确认| I{"核对事务"}
    I --> J["XA · S07、S08、S13、S15 至 S18、S44"]
    I --> K["普通事务 · S06、S10、S12、S19、S43"]
```

| 观察到的错误 | 先核对什么 | 定位入口 |
|---|---|---|
| `SubscriptionLockedException` | 同一路径是否已有活跃订阅或未释放的生成器。不要删除锁文件 | [SubscriptionLock](src/Storage/SubscriptionLock.php) |
| `BootstrapException` | 账号权限、全局变量、采集窗口、待决 XA 和外键检查 | [Bootstrap](src/Bootstrap.php) |
| `NOT_FOUND`、`SERVER_CHANGED`、`DATABASE_CHANGED`、`CASE_MODE_CHANGED` | 文件路径、源 UUID、库名及 lower_case_table_names | [启动校验](src/Bootstrap.php) |
| `BINLOG_PURGED`、`INVALID_POSITION`、`HISTORY_MISMATCH` | 日志清单、文件长度、上次确认位置、摘要和轮转证据。写入时位置冲突也可能报 INVALID_POSITION | [BinlogHistory](src/Binlog/BinlogHistory.php) |
| `INVALID_SCHEMA`、`STORAGE_ERROR` | 断点版本、摘要格式、表数量、SQLite 可读写性、磁盘余量和 WAL | [CheckpointStore](src/Storage/CheckpointStore.php) |
| `BinlogException` | 首个失败事件的文件、位置、类型、列序和位图，先检查此前的 DDL | [SchemaDecoder](src/Binlog/SchemaDecoder.php)、[Layout](src/Binlog/Field/Layout.php) |
| `XA_NOT_FOUND`、`INVALID_XA` | 完整分支标识、准备段是否早于起点、准备段记录是否缺失或损坏 | [XaStore](src/Storage/XaStore.php) |
| 回调抛出异常 | 确认下游是否已经生效，再核对 SQLite 上次确认位置及待决分支 | [SubscriptionSession](src/SubscriptionSession.php) |

报告问题时附上场景编号、代码版本和工作区差异、MySQL 配置、最小 SQL 顺序、故障注入时刻、最后确认与首个异常位置、预期和实际回调、待决数量及复现命令。字段问题附脱敏后的前后列序，XA 问题附准备段和结束段标识。不要附凭证或原始业务载荷。

<a id="scenarios"></a>

## 3. 验收场景

一项 1 分，所有断言均满足才计分。失败计 0 分，未运行、跳过和仅静态审查分别标记。每轮记录通过数、计划数和未执行清单。漏交付、最终结果确定前提前回调、提交与回滚状态错标、字段错配、确认越界或丢失待决 XA 任一项均阻断发布，其他项目得分不能抵消。

<a id="verification"></a>

### 验证进度

以 `734f6c7` 为基线，按当前工作区的分支记录结果。**待实现**表示尚有代码差距，**已实现，待验证**表示行为已有实现但缺少对应验证，**离线验证通过**和**实机验证通过**仅覆盖列出的输入。**验证失败**需附失败输入、版本和实际输出。对于尚未确认源端是否产生的日志，先标注“待采样”，不预设事件序列。

| 场景 | 现有证据 | 下一次验证 |
|---|---|---|
| S01 至 S07、S09 至 S12 | 本轮复跑单元、集成、Docker 恢复及万行回放，详见[记录](#baseline) | 扩展并发采集和多文件历史样本 |
| S08、S13、S15、S16 | 两版本的 XA 集成测试通过。S08 共 37 次回调，应用 29 笔提交，另有 8 笔回滚 | 扩展待决分支数量和故障时序 |
| S14、S17、S19、S20 | 已有用例，首轮未单独计分 | 按编号核对各分支，S20 区分结构演进与预期拒绝 |
| S18、S21 至 S25 | 已有离线用例通过，包含日志样本与构造流 | 源端实际回滚分组另见 S36 |
| S26、S27、S30 | 原有离线分支及分区名大小写用例通过 | 核对真实 QUERY、源端分区名拼写及心跳到达时序 |
| S28、S31、S32 | 本地摘要格式、整数边界、六条 DDL 重试与库级归属已离线验证 | 实机核对历史变化、时区、缺列和分区数据 |
| S29 | 两版本、两种元数据模式的 [HistoryTest](tests/Integration/HistoryTest.php) 通过，别名和错误重试另有离线用例 | 增加其他源编码时核对真实成员字节 |
| S33 | 显式库名、DEFAULT 和名为 encryption 的外库均已采样 | 新版本复核省略 DEFAULT 时的源端行为 |
| S34、S35 | DDL 回滚重试、未知 QUERY、保存点、外库过滤及错误码已离线验证 | 按源端样本扩充明确可忽略的对象类型 |
| S35 运维语句 | 单数 FLUSH TABLE 的空列表、单表和多表写法已实测，其他分类有离线覆盖 | 继续核对其他运维语句的真实 QUERY |
| S36 | 已验证 GTID OFF 和强制 GTID 一致性下的混合写入、XA 回滚和独立 COMMIT | 同一版本切换 GTID 设置作对照 |
| S37 | 已采集字典与 FULL 成员，两版实机验证 XA 恢复 | 区分源端拒绝的 SET 定义与可回放的协议样本 |
| S38 | 两版本普通事务与 XA 均通过，注释未保留 | 新版本改变日志写法时补样本 |
| S39 | 离线验证本地回滚、清空和确认。实机验证 `reset()` 采集失败和主动放弃旧待决记录 | 扩大采集窗口并发写入量 |
| S40、S41 | 离线验证通过，覆盖原始事件流、具名行解码、事务订阅及轮转 | 实机复验三个公开入口从历史前缀切入实时流、轮转后重连 |
| S42 至 S44 | 离线验证通过，覆盖连续改名、10 万行事务、混合事务重试、XA 重启及切换镜像策略 | 实机对照源端列序、建表写入的日志边界和 XA 准备段 |
| S45 | 两版本实机验证 latin1、utf8mb4 和 binary，覆盖 ALTER、断点恢复与重新采集 | 增加编码时须证明能唯一还原成员字节 |
| S46 | 两版本、两种元数据模式通过，含位字面量、DDL 回放、重启和重新采集 | 其他字符集的位字面量仍需逐一核对源端字节 |
| S47、S50 | 低精度配置下离线及四组实机验证通过，含改列、重启、XA 提交及回滚 | 其他 PHP 小版本继续核对浮点格式 |
| S48、S49 | 字段边界、上游场景和两份真实事件集合通过，详见[记录](#field-results) | 增加真实字段样本时保留输入、源端字节及 PHP 预期值 |
| [S51 至 S60](#sql-cases) | 逆向事件与 SQL 提案，未实现、未验证 | 先独立验证逆向事件，再核对单行 SQL 和两种执行方式的恢复结果 |

### 已建立的恢复与字段用例

| 编号 | 输入量和执行分支 | 预期数据或行为 | PHPUnit 用例 → 排查模块 |
|---|---|---|---|
| S01 | 固定 P0，比较 INSERT、UPDATE 和再加 1 条 ALTER 的两段日志 | 前两笔允许保留 P0，依次读到金额 37、38。含 ALTER 的窗口拒绝发布 | [HistoryTest](tests/Integration/HistoryTest.php) → Bootstrap、BinlogHistory |
| S02 | 同一源上重置日志，重排两个 INT，重建同文件名同位点但内容不同的日志 | AUTO 和 RESUME 均报 HISTORY_MISMATCH，零业务回调，旧断点不变 | [RecoveryTest](tests/Docker/RecoveryTest.php) → ReplicationConnection、BinlogHistory |
| S03 | 2 行、2 次 ALTER，逐事务恢复。latin1 配置，中文列、État 和 Étape 忽略大小写改名，重排同类型列 | 第一行 金额=37、État=8，第二行 status=80、金额=370。新索引指向 status。ENUM 和 SET 各自返回原成员 | [HistoryTest](tests/Integration/HistoryTest.php) → IdentifierCase、TableEditor、Layout |
| S04 | 停机期间插入 2 行，改序、增删列、改名、轮转、同名重建，混入外库同名表 | 各版本列名和 NULL 按当时结构返回，重建后只见 latest=42，外库不混入 | [SchemaDecoderTest](tests/Integration/SchemaDecoderTest.php) → SchemaDecoder、SchemaRepository |
| S05 | 1 次会话级 MINIMAL UPDATE，先严格后放行 | 默认拒绝且断点不变。放行后 before={id:1}、after={金额:22}、变化列仅金额 | [HistoryTest](tests/Integration/HistoryTest.php) → SubscriptionSession、Event |
| S06 | DDL 回调抛异常、SQLite 中止、回调期间强杀进程 | 旧结构和位点保留，重启只重放未确认事务 | [SubscribeTest](tests/Integration/SubscribeTest.php) → SubscriptionSession、CheckpointStore |
| S07 | 1 笔待决 XA、1 笔普通事务，源库正常重启，清除旧文件后提交 XA，再强杀重启 | 先收到 id=5，再收到 {id:4,b:40,a:50}。空闲轮转无回调，重启后下一行 id=6 | [RecoveryTest](tests/Docker/RecoveryTest.php) → BinlogHistory、XaStore |
| S08 | 32 个 XA 分支，24 提交、8 回滚，穿插 4 笔普通事务及 1 笔结束标记，每 4 次回调恢复一次 | 共 37 次回调，29 笔 COMMITTED、8 笔 ROLLED_BACK，顺序与结束段一致。仅应用 29 笔提交后主键集合与源表一致，待决数为 0 | [XaTest](tests/Integration/XaTest.php) → XaStore、事务组装 |
| S09 | 1 个 SQLite 路径下并发启动，强杀持锁进程后再启动 | 拒绝第二消费者，允许只读查询，进程退出后可接管 | [StartupTest](tests/Integration/StartupTest.php) → SubscriptionLock |
| S10 | 1,001 个空事务，另测心跳和半笔事务中断 | 批次写入 1,000 和 1,001 的边界。中断只确认此前完整事务 | [SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php) → SubscriptionSession |
| S11 | 1 个 ON DELETE CASCADE 子表，开启检查后 `reset()` | 拒绝采集并保留旧断点 | [HistoryTest](tests/Integration/HistoryTest.php) → Bootstrap |
| S12 | 预写 100 笔 × 100 行，每行 128 字节载荷。第 50 笔后改序并轮转，回放到第 5,000 行停订再恢复 | 100 笔 DML、1 笔 DDL。id 连续 1 至 10,000，a=id，b=-id，列序从 id,a,b,v 变为 id,b,a,v。两次重载断点均一致 | [ReplayTest](tests/Workload/ReplayTest.php) → 复制流、结构、SQLite |
| S13 | 1 笔 MINIMAL XA UPDATE 写入 NULL，穿插 1 笔 INSERT。准备和恢复结束段时分别切换严格模式，提交与回滚各一轮 | 严格模式两次拒绝，待决数分别保持 0 和 1。放行后先收到 id=2，再收到 before={id:1}、after={v:null}，待决清零 | [XaTest](tests/Integration/XaTest.php) 的 testPartialXaImagesAreCheckedAtPrepareAndAfterRestart → SubscriptionSession、XaStore |

### 补充场景与现有用例的对应关系

以下场景以现有 PHPUnit 代码为基础整理。它们没有单独计入首轮分数，下一轮按编号记录结果。

| 编号 | 输入量和执行分支 | 预期数据或行为 | PHPUnit 定位 |
|---|---|---|---|
| S14 | 分别替换 UUID、库名、大小写模式、文件名、非法位置或损坏结构。再模拟 `reset()` 写入失败 | 对应原因可区分。校验失败不覆盖旧断点，重置写入失败保留完整快照 | [StartupTest](tests/Integration/StartupTest.php)、[CheckpointStoreTest](tests/Unit/CheckpointStoreTest.php) |
| S15 | 1 个 XA 分支，分别在 PREPARE 写入、结束段回调、结束段确认阶段注入异常，分别覆盖提交和回滚 | 准备失败无待决记录且位点不动。后两种失败均保留准备段，再次交付同一事务，成功后清零 | [XaTest](tests/Integration/XaTest.php) · `testPrepareAndCommitAreAtomicWithCheckpoint` |
| S16 | 起点前已有 1 个待决分支，分别打开和关闭检查，再比较 `reset()` 与 RESUME | 开启时阻止首次采集和重置，已有断点可以续读。关闭时若缺少准备段，独立 COMMIT 和 ROLLBACK 均报 XA_NOT_FOUND。不得越过缺失的分支交付后续事务 | [XaTest](tests/Integration/XaTest.php) · `testPendingXaCheckProtectsFreshStartAndResetOnly`、`testPreparedBeforeSubscriptionCannotBeSilentlySkipped` |
| S17 | XA 分支 A 持有 id=1，普通事务 B 写 id=2。在回调中分别制造锁等待和死锁 | 1205 或 1213 向上传播。保留 A 的准备段，重试依次收到 id=2、id=1，待决数归零 | [XaTest](tests/Integration/XaTest.php) · `testSourceLockWaitInCallbackLeavesPreviousPrepareRecoverable`、`testCallbackDeadlockVictimCanRetryWhileXaIsPending` |
| S18 | 重放 3 份各 40 个事件的 XA 日志，另注入准备段摘要错误、无效载荷和分支不匹配 | 匿名及带标签 GTID 正确恢复，单阶段提交直接交付。含订阅行的 XA 回滚应恢复原行并交付 ROLLED_BACK。损坏和不匹配的输入必须拒绝 | [离线 XaTest](tests/Unit/XaTest.php)、[用例来源](tests/fixtures/README.md) |
| S19 | 1 笔跨 2 表事务包含 3 次插入、1 次更新、1 次删除。另以 2 行数据做 CREATE TABLE AS SELECT | 第一笔仅 1 次回调，事件依次为插入、插入、插入、更新、删除。建表事务先 DDL 再 2 行，一起确认 | [SubscribeTest](tests/Integration/SubscribeTest.php) · `testCommitGroupsStatementsAndOnlyWritesPositionForDml`、`testCreateSelectIncludesRowsBeforeAck` |
| S20 | 回放本地、Canal 和 Maxwell 的 DDL 数据集，按数据集顺序执行，逐步重载快照 | 列序、类型、索引成员及引擎符合预期。合法但不支持的操作应停止。手写非法 SQL 的诊断细节不计入兼容性验收 | [DdlRegressionTest](tests/Unit/Schema/DdlRegressionTest.php)、[SchemaMysqlTest](tests/Integration/SchemaMysqlTest.php)、[样本数量及差异](tests/fixtures/README.md) |

<a id="rollback-cases"></a>

### 回滚交付专项 · S21 至 S24

以下场景不计入首轮结果。普通回滚使用明确给定的日志事件序列，不假定每次源端执行 ROLLBACK 都会生成这些行。

| 编号 | 输入量和执行分支 | 预期数据或行为 | PHPUnit 定位 |
|---|---|---|---|
| S21 | 离线组装 BEGIN、2 行订阅库 DML、ROLLBACK。两行分别带 InnoDB 和 MyISAM 历史结构 | 1 次 ROLLED_BACK 回调，2 行原序保留，前后镜像不互换。两种状态判断互斥。应用按引擎筛选后只处理选中的行 | [RollbackTest](tests/Unit/RollbackTest.php) |
| S22 | 1 笔带行回滚后接 1 笔提交。回滚回调直接返回，再以返回 `false` 重复同一场景 | 每轮回调 2 次，业务仅应用 1 笔。第二次回调内可见回滚结束位点，确认后重启不重发 | [RollbackTest](tests/Unit/RollbackTest.php) |
| S23 | XA A 准备 2 行，普通 B 提交，重启后 A 回滚。分别注入回调异常和 SQLite 确认失败 | 回调拿到 A 的原序行、历史结构、准备段和回滚段标识。失败时仍停在 B 后，A 待决。再恢复只重试 A 的 ROLLED_BACK，成功后清除 A 并推进位点 | [RollbackTest](tests/Unit/RollbackTest.php) |
| S24 | 分别输入空普通回滚、仅外库行的 XA 回滚，以及准备段缺失或损坏的独立 XA 回滚 | 前两种零回调，可正常确认。后两种零回调，分别报 XA_NOT_FOUND、INVALID_XA，保留上次已确认位点 | [RollbackTest](tests/Unit/RollbackTest.php) |

<a id="review-cases"></a>

### 新增验收 · S25 至 S50

这些编号未计入首轮实测。S25 见 [RollbackTest](tests/Unit/RollbackTest.php)，S26、S27、S32、S33 见 [DdlDeliveryTest](tests/Unit/DdlDeliveryTest.php)，S28 见 [CheckpointStoreTest](tests/Unit/CheckpointStoreTest.php) 和 [HistoryTest](tests/Integration/HistoryTest.php)，S29 见 [RowDecoderTest](tests/Unit/RowDecoderTest.php)，S30 见 [SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php)，S31 见 [RowDecoderTest](tests/Unit/RowDecoderTest.php) 和 [SubscribeTest](tests/Integration/SubscribeTest.php)，S34、S35 见 [QueryRoutingTest](tests/Unit/QueryRoutingTest.php)，S37 见 [BinaryMemberTest](tests/Unit/BinaryMemberTest.php)。S33、S35、S36、S38 的源端回归见 [SourceQueryTest](tests/Integration/SourceQueryTest.php)。S37、S45、S46 的字典、转换和重启见 [HistoryTest](tests/Integration/HistoryTest.php)。S39 见 [CheckpointStoreTest](tests/Unit/CheckpointStoreTest.php)、[SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php)、[StartupTest](tests/Integration/StartupTest.php) 和 [XaTest](tests/Integration/XaTest.php)。S40、S41 见 [ContinuityTest](tests/Unit/ContinuityTest.php)，S42 至 S44 见 [DdlDeliveryTest](tests/Unit/DdlDeliveryTest.php)、[SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php) 和 [BinaryMemberTest](tests/Unit/BinaryMemberTest.php)。示例里的事件名省略了与判断无关的头部和控制事件。

#### S25　同一条 XA ROLLBACK 的三种上下文

设当前断点 P0，A 和 B 是两个不同的完整 XA 标识。用下面三条独立日志序列判断该从何处恢复行。第一条为离线构造的边界用例，不假设所有回滚都会产生这样的日志。

| 日志序列 | 预期回调 | 位点和待决记录 |
|---|---|---|
| START A → INSERT id=7 → END A → ROLLBACK A | 一次 ROLLED_BACK，`getAfter() === ['id'=>7]`，`getPrepareGtid() === null` | 成功后确认回滚段。不读、不删准备段。回调失败时仍在 P0，重读整个分支 |
| START A → INSERT id=7 → END A → PREPARE A → 普通事务 id=8 → ROLLBACK A | 先交付 id=8 的 COMMITTED，再交付 id=7 的 ROLLED_BACK。准备时无回调 | 准备后待决数为 1。回滚回调抛异常时保留该记录和 id=8 的确认位置，重试成功后待决数为 0 |
| 只有独立 ROLLBACK A，找不到准备段 | 零回调，`XA_NOT_FOUND` | 停在 P0。即使后面有普通事务也不越过该错误 |

反例为 `START A → ROWS → END A → ROLLBACK B`。标识不一致时抛 `BinlogException`，零回调，不得误删 B 的准备段。起点前准备的事务即使出现在 `XA RECOVER` 中，也不能从标识推断它只涉及外库。已保存且行数为零的分支按 S24 处理。

#### S26　交换双方都要判断订阅范围

沿用[分区示例](#ddl-examples)的表定义和数据。在独立测试库 archive 准备同样结构的表，确保交换双方的引擎、字符集、排序规则和行格式一致。每行从 P0 独立开始，以下简写均表示 `ALTER TABLE 左表 EXCHANGE PARTITION p0 WITH TABLE 右表`。

| 左表 | 右表 | 订阅 shop 时的期望 |
|---|---|---|
| shop.orders | shop.staging | 1 笔事务、1 条 DDL，能识别 orders、p0、staging。零合成行事件，成功后确认 P1 |
| archive.orders | shop.staging | `BinlogException`，零回调，断点仍为 P0。必须识别右侧的订阅表 |
| shop.orders | archive.staging | 同样停止，不能只处理左侧 |
| archive.orders | archive.staging | 零回调，正常停止并刷新空事务后确认 P1 |

省略右侧库名时用 QUERY 默认库补全。例如默认库为 shop，左表写 `archive.orders`、右表只写 `staging`，预期与第二行相同。跨库路径先用解析和订阅范围的离线输入核对，再用目标版本实际允许的 SQL 验证。

补充大小写用例。在 `lower_case_table_names=1` 下，若 QUERY 原文为 `ALTER TABLE Shop.Orders EXCHANGE PARTITION Part_A WITH TABLE Shop.Staging`，则两项库表名分别为 `shop.orders` 和 `shop.staging`，第一项 `partition === 'Part_A'`。以日志中标识符的拼写为准，不推断客户端发送前的大小写。

#### S27　空间参考系和空间索引

向 QUERY 解析器输入两种 CREATE。第一项使用真实语句的完整定义，表中仅列出判别前缀。第二项预先准备有 `pt POINT NOT NULL SRID 4326` 的 InnoDB 表。

| 输入 | 预期结果 |
|---|---|
| `CREATE SPATIAL REFERENCE SYSTEM` 开头的有效语句 | 不生成表 DDL、不报「缺少 INDEX」。紧随其后的 INSERT id=9 是首笔业务回调 |
| `CREATE SPATIAL INDEX sx ON shop.geo(pt)` | 1 条 DDL。确认后索引 sx 类型为 SPATIAL，列为 `['pt']`，重启仍存在 |

另用 `CREATE UNIQUE INDEX uq ON shop.t(a)` 和 `CREATE FULLTEXT INDEX ft ON shop.docs(body)` 验证两个正例。预先准备无重复值的 a 和 TEXT 类型的 body。分别核对唯一属性、全文索引类型和列名。

#### S28　区分损坏的本地摘要和源端历史变化

使用同一有效 v5 断点的独立副本，保持表结构、文件名和位置不变。只修改 `cdc_checkpoint.history_digest` 这一列。

| 输入 | `getCheckpoint()` | `subscribe($callback, StartupMode::RESUME)` 的预期 |
|---|---|---|
| SQL NULL、空串、`'abc'`、64 个 g，逐项测试 | `INVALID_SCHEMA` | 本地拒绝，无需连接 MySQL |
| 保持 64 个小写十六进制字符，只改变原摘要最后一位 | 正常读取，不连接 MySQL | 同一源、文件可用且边界合法时，摘要比对报 `HISTORY_MISMATCH` |
| 未改动的有效摘要 | 正常读取 | 从断点继续，只交付随后追加的标记事务 |

两条失败路径都要求零回调，不能用当前日志重算并覆盖原记录。若文件本身已经不存在，按 S14 报 `BINLOG_PURGED`。

<a id="charset-cases"></a>

#### S29　FULL 枚举成员先解码再比较

历史列为 `ENUM('é','ö') CHARACTER SET latin1`。具名行中，编号 1 应返回 UTF-8 字符串 `'é'`，`bin2hex($value) === 'c3a9'`。对同样成员的 SET，掩码 3 应返回 `'é,ö'`。

| TABLE_MAP 输入 | 期望 |
|---|---|
| MINIMAL 无成员定义，或 FULL 成员字节依次为 `e9`、`f6` | 两种模式的具名行和值类型完全一致 |
| FULL 成员次序变为 `f6`、`e9` | `BinlogException`，不交付、不确认 |
| FULL 第一项的源字节为 `c3a9`，第二项仍为 `f6` | 按 latin1 解码后第一项与历史 é 不同，拒绝映射 |

再单独构造只有一个成员 é 的列，FULL 唯一成员的源字节为 `c3a9`。这组输入与历史 UTF-8 字节完全相同，按 latin1 解码后却是两个字符，仍须拒绝。此例专门防止在转码前按字节相等提前放行。

**扩展字符集。** 对每一行独立建立只有一个成员的 ENUM 和 SET 列，写入编号或掩码 1。以下字节仅指 FULL 中的成员内容，不含长度前缀。MINIMAL 使用历史定义。两种模式的具名行均应得到相同的 UTF-8 字符串。

| 列字符集 | FULL 源字节（十六进制） | 期望成员 | 期望 UTF-8 字节 |
|---|---|---|---|
| utf16、ucs2 | `00e9` | é | `c3a9` |
| utf16le | `e900` | é | `c3a9` |
| utf32 | `000000e9` | é | `c3a9` |
| ujis | `c6fc` | 日 | `e697a5` |
| koi8r | `f1` | Я | `d0af` |
| koi8u | `b7` | Ї | `d087` |
| utf8、utf8mb3、utf8mb4 | `c3a9` | é | `c3a9` |

反例为 utf16 列的历史成员 é，源字节却为 `e900`。不得按主机字节序放行。无法可靠转码或转换后不匹配时抛 `BinlogException`，零回调，断点仍为 P0。普通文本列继续按[字段示例](#values)保留源字节。

<a id="heartbeat-cases"></a>

#### S30　历史扫描和空闲心跳

离线给同一段合法的物理事件流插入 HEARTBEAT 和 HEARTBEAT_V2。对照组不插心跳。以下位置只用于说明字节边界。

| 输入 | 期望 |
|---|---|
| 已验证到 300，目标 500。插入报告位置 800 的心跳，再输入长度 200、结束位置 500 的物理事件 | 心跳后仍在 300，不提前完成校验。最终摘要和无心跳对照组完全一致，业务回调数相同 |
| 相同输入，但物理事件结束位置改为 501，长度仍为 200 | `HISTORY_MISMATCH`，零业务回调，断点不变 |
| 已追平、无待刷新事务，连续收到 3 个心跳 | 零业务回调、零 SQLite 位点更新。请求 stop 后在下一次事件检查时退出 |
| 已有 1 笔待刷新空事务结束于 300，满 1 秒后收到位置 800 的心跳 | 只确认 300 和该事务对应的摘要，不写入 800 |

若目标仍为 500，物理进度停在 300 且持续收到心跳，在首次检测到无进展时间达到读取超时的心跳上抛 `RuntimeException`。异常包含目标 500 与实际位置 300，原断点不动。计时仅用于固定历史前缀。实时空闲订阅不受此限制。该离线用例不推断 MySQL 一定会在历史事件中间发送心跳。

**触发时刻示例。** `events()` 或 `rows()` 请求 7.5 秒心跳，读超时 15 秒。以最后一次物理进展为 0 秒，心跳分别在 7.5、14.999、22.5 秒到达。前两次继续等待，第三次抛异常。若第二次恰好在 15 秒到达，则第二次即停止。22.5 秒是此例的检测时刻，实际间隔受网络和调度影响。完全收不到报文时由底层读取超时处理。

#### S31、S32　字段输出和破坏性 DDL

| 编号 | 执行分支 | 通过条件 |
|---|---|---|
| S31 | 在 MINIMAL、FULL 元数据下分别重放[字段示例](#values)，切换 PHP 时区，再试缺列更新 | 各模式下完整行严格等于示例数组。数值、时区、NULL 和字节断言逐项相同。缺列更新先拒绝，再按配置重试成功 |
| S32 | 独立执行[分区示例](#ddl-examples)中的 6 条操作，每种先让回调抛异常，再从 P0 重试 | 首次不确认，重试得到相同 DDL 和对象。成功后位点为 P1，零合成行事件。源表主键集合及库表存续情况逐项符合示例 |

**S32 补充，库级事件归属。** 分别从含 0、1、2、100 张表的 `shop` 快照开始，执行 `DROP DATABASE shop`。每轮只交付 1 条 DDL，`getDatabase() === 'shop'`，`getTable() === null`，`getSchema() === null`。`getSchemaChanges()` 分别含 0、1、2、100 项，每项保留原表名和原结构，删除后的表名和结构均为 `null`。回调失败仍保留原表清单。确认后重载断点，表清单为空且库标记为已删除。

对照组从仅含 `orders` 的同一快照执行 `DROP TABLE shop.orders`。此时 `getTable() === 'orders'`，`getSchema()` 为删除前的结构，确认后库仍存在。两组都只有 1 项结构变化，事件归属见[设计说明](design.md#ddl-impact)。

<a id="database-options"></a>

#### S33　ALTER DATABASE 的默认库与选项

在 MySQL 8.0、8.4 的隔离实例上逐条执行，记录完整小版本、默认库、服务端结果和实际 QUERY。源端拒绝或未记录的写法单列原因，不计为解析成功。若服务端改写语句，按日志文本回放。下表对每个输入独立验收，默认库为 `shop`，原排序规则为 `utf8mb4_0900_ai_ci`。

| QUERY 输入 | 预期 |
|---|---|
| `ALTER DATABASE shop ENCRYPTION = 'Y'` | 归属 shop，1 条库级 DDL，表清单与库默认排序规则均不变 |
| `ALTER DATABASE DEFAULT ENCRYPTION = 'Y'` | 同上，使用 QUERY 默认库 |
| `ALTER DATABASE ENCRYPTION = 'Y'` | 8.0.46 和 8.4.13 在等号处拒绝，未写入 QUERY。构造输入的分类仅作为离线用例 |
| `ALTER DATABASE encryption CHARACTER SET latin1` | 若日志以此形式指定外库 encryption，订阅 shop 时零回调，不得修改 shop 默认字符集 |
| `ALTER DATABASE shop COLLATE utf8mb4_bin` | 1 条库级 DDL，确认后默认排序规则为 `utf8mb4_bin`，既有列的排序规则不变 |

实测两版本均保留 `ALTER DATABASE DEFAULT ENCRYPTION = 'Y'` 原文，以 QUERY 库名归属。指定外库 encryption 时，带反引号和不带反引号的两条 QUERY 均以 encryption 为库名。业务库只交付显式加密、DEFAULT 加密和 COLLATE 三条 DDL。

库级事件的 `getTable()` 和 `getSchema()` 均为 `null`，上述 ALTER 的 `getSchemaChanges()` 为空。另以带反引号的库名 `encryption` 验证标识符不被当成选项。

#### S34　事务内 DDL 后出现普通回滚

离线构造异常边界。P0 的 shop 中没有 `tmp` 表。依次输入 `BEGIN → CREATE TABLE shop.tmp (id INT) → ROLLBACK`，并在后面追加一个标记事务。期望在 ROLLBACK 抛 `BinlogException`，零回调，标记事务未交付。重载 SQLite 后位点和摘要仍为 P0 的值，表清单无 `tmp`。从 P0 重放同一输入仍在同一处停止。

本例检查临时结构不能泄漏到已确认快照，不要求 MySQL 实际执行上述 SQL 时生成同一日志组。没有 DDL 的普通回滚按 S21、S22 交付。

<a id="query-cases"></a>

#### S35　事务内外的 QUERY 分类

以下各行从 P0 独立开始。箭头表示事件顺序，`ROWS` 省略 TABLE_MAP。`UNKNOWN` 表示测试中注入的未分类结果，不要求源端接受虚构 SQL。分类和当前实现差异见[设计说明](design.md#query-routing)。

| 输入 | 预期交付和确认 |
|---|---|
| `BEGIN → SAVEPOINT s → ROLLBACK TO s → ROWS id=7 → XID` | 仅在 XID 交付 1 笔 COMMITTED，含 id=7。保存点处不确认 |
| `XA START A → SAVEPOINT s → RELEASE SAVEPOINT s → ROWS id=8 → XA END A → PREPARE A` | 零回调，准备成功后才确认该段，待决数为 1。独立 COMMIT A 后交付 id=8 并清除记录 |
| 外库建表并写行的日志组，随后是 shop 的 INSERT id=9 | 外库组零回调，完整结束后可按空事务规则确认。首笔业务回调只有 id=9 |
| 已识别的独立空间参考系 DDL，随后是 shop 的 INSERT id=9 | 同 S27，首笔业务回调只有 id=9 |
| `BEGIN → ROWS id=7 → UNKNOWN → XID`，或在活动 XA 分支内遇到 UNKNOWN | 在未知语句处抛 `BinlogException`，零回调，不写准备段，位点仍为 P0 |
| 独立 UNKNOWN、语句形式的 INSERT、QUERY 错误码非零，分别输入并追加标记事务 | 各自在首个异常处停止。不得把该语句当成空事务，不交付后续标记事务 |

**业务库的运维语句。** 以下只适用于错误码为 0 的 QUERY。按顶层关键字识别，账号名、对象名和语句正文中的关键字不参与分类。

| 类别 | 可以忽略的范围 |
|---|---|
| 账号和授权 | `CREATE/ALTER/DROP/RENAME USER`、`CREATE/DROP ROLE`、`SET DEFAULT ROLE`、`GRANT`、`REVOKE` |
| 表维护 | `ANALYZE TABLE`（含 UPDATE、DROP HISTOGRAM）、`OPTIMIZE TABLE` |
| 刷新 | `FLUSH` 的 PRIVILEGES、HOSTS、STATUS、USER_RESOURCES 及其组合，或 `FLUSH TABLE`、`FLUSH TABLES`（可带表名列表） |
| 可加载函数 | `CREATE AGGREGATE FUNCTION` |

- `FLUSH TABLE`、`FLUSH TABLE shop.orders`、`FLUSH TABLE shop.orders, shop.items` 与对应的 TABLES 写法预期相同。表名列表和 `FLUSH PRIVILEGES, STATUS` 属于不同语法分支。`FLUSH TABLES, PRIVILEGES` 等非法混排不列入验收，不约束非法输入的异常文案。
- 从 P0 开始，分别输入一条独立语句，如 `ANALYZE TABLE shop.t UPDATE HISTOGRAM ON id`。正常停止后位点到该语句末尾，表结构不变，零回调。重启后首笔 `INSERT id=9` 只交付一次。普通事务内仍等结束事件，活动 XA 中遇到这些语句应停止。
- 从 P0 分别输入 `REPAIR TABLE t`、未识别的 FLUSH 子项、其他未分类的 SET、临时表 DDL 或非零错误码的 GRANT，随后追加标记行。预期零回调、位点仍为 P0。修复表可能影响行，临时表涉及会话状态。表空间、日志文件组等未确认的类别继续停止。订阅 `mysql` 系统库时不能据此忽略可能影响系统表的运维操作。

<a id="engine-cases"></a>

#### S36　混合引擎回滚的源端采样

在 MySQL 8.0、8.4 分别使用独立测试表 `tx_t(id INT PRIMARY KEY) ENGINE=InnoDB` 与 `nt_t(id INT PRIMARY KEY) ENGINE=MyISAM`。从两张空表和已初始化的 P0 开始，每组独立执行。记录 GTID 模式、会话日志格式、各语句返回值、错误码和警告。

| 写入连接操作 | 核对内容 |
|---|---|
| `BEGIN → INSERT INTO tx_t VALUES (1) → INSERT INTO nt_t VALUES (2) → ROLLBACK` | 若两次写入均成功且完成回滚，另一个连接应查到 tx_t 为空、nt_t 仅有 id=2。若源端限制混合写入，记录拒绝位置及实际落表结果 |
| `XA START 'A' → INSERT INTO nt_t VALUES (3) → XA END 'A' → XA ROLLBACK 'A'`，不执行 PREPARE | 记录源端是否允许该分支、是否写入 id=3、是否出现独立事务组或带行的直接回滚。不得预设一定出现 XA 回滚事件 |

本轮隔离实例的结果如下。两组 GTID 设置不同，不能把差异直接归因于版本。

| 操作 | 8.0.46，GTID OFF | 8.4.13，GTID ON，强制一致性 |
|---|---|---|
| 普通混合写入再回滚 | 回滚警告 1196，仅 nt_t(2) 留存并以独立 COMMIT 交付 | 写 nt_t(2) 时被 GTID 一致性限制拒绝（1785），两表均无该组写入，零回调 |
| XA 写 nt_t(3) 后直接回滚 | 警告 1196，id=3 保留 | 警告 1196，id=3 保留 |

两版本的 id=3 均在普通 `BEGIN → TABLE_MAP → WRITE_ROWS → COMMIT` 组中交付，QUERY 错误码为 0。回调为 COMMITTED 且无 XA 标识，不能根据客户端发出的 XA ROLLBACK 改写状态。

实验结束并处理完源端分支后，追加一笔独立提交的标记行 `tx_t(99)`。逐组记录 GTID、XA 标识、QUERY 原文与 `error_code`、行镜像、结束事件和结束位点，再对照回调和 SQLite。以实际日志组为准，每个可识别且有订阅事件的结束段按顺序回调一次。未记录的行不补造，独立提交的非事务表变更不并入另一回滚段。无异常时标记行交付一次，确认后重启不重发。遇到非零错误码、未知边界或缺失准备段时，保留最后确认状态，不得越过错误交付标记行。

<a id="binary-members"></a>

#### S37　二进制 ENUM、SET 的断点恢复

```sql
CREATE TABLE t (
  e ENUM(X'61', X'E9') CHARACTER SET binary,
  s SET(X'00', X'FF') CHARACTER SET binary
);
```

先分别建仅含 ENUM、仅含 SET 的表，再验证组合表。用 utf8mb4 采集连接记录建表结果、警告、`COLUMN_TYPE`、`HEX(COLUMN_TYPE)`、字符集、排序规则及 `SHOW CREATE TABLE`。用数值写入成员，比较 `HEX(e)`、`HEX(s)`、FULL 的成员字节和两种元数据模式下的回调。源端拒绝的输入单列，不能把人工构造的字典样本当作实测结果。

8.0.46 与 8.4.13 实测 ENUM 单列可建表，字典为 `enum('a',x'e9')`。二进制 SET 含 `X'FF'` 时，单列和组合建表均被源端拒绝（警告 1366、错误 3507）。因此原样本和 S44 的 `ff` 仅用于离线协议回放。实机正例将 SET 改为 `SET(X'00',X'C3A9') CHARACTER SET binary`，位图 3 的结果为 `002cc3a9`，两种类型的字典字符集、排序规则均为 NULL。

两版本的实机正例中，ENUM、SET 的 `HEX(COLUMN_TYPE)` 分别为 `656E756D282761272C782765392729`、`73657428275C30272C27C3A92729`。FULL 模式下，组合表的 TABLE_MAP 可选字段中，类型 6 的负载为 `02016101e9`，类型 5 的负载为 `02010002c3a9`。两者均以成员数量 2 开头。XA 准备后先交付另一笔标记行，重启后仅交付一次 XA 行，再清除待决记录。

1. 离线确认建表，在 SQLite 重新打开断点。成员顺序按十六进制分别为 `[61, e9]` 和 `[00, ff]`。用构造的字典输入初始化后应得到相同结果，包括 `CHARACTER_SET_NAME` 和 `COLLATION_NAME` 同为 NULL 的二进制 ENUM、SET。普通文本枚举和 VARBINARY 保持原字典定义。
2. 分别构造 MINIMAL 和 FULL，写入 ENUM 序号 2、SET 位图 3。准备 XA A 后零回调且待决数为 1。重启并提交 A 后只回调一次，`bin2hex($after['e'])` 为 `e9`，`bin2hex($after['s'])` 为 `002cff`（中间为逗号）。待决数归零。
3. 将 FULL 中第二个 ENUM 成员从 `e9` 改为 `c3a9`。应在交付前停止，保留原断点和历史成员。构造流只验证给定字节的处理。

<a id="savepoint-samples"></a>

#### S38　保存点注释的源端采样

在 MySQL 8.0、8.4 的 ROW 模式下分别使用普通事务和允许保存点的 XA 分支。写入 id=7，执行 `/*trace*/ SAVEPOINT s`，写入 id=8，执行 `ROLLBACK /*c*/ TO SAVEPOINT s`、`RELEASE /*c*/ SAVEPOINT s`，然后提交。另跑一组无注释的对照。记录源端执行结果、实际 QUERY 原文、行事件和结束位点，包括未生成对应 QUERY 的情况。

8.0.46、8.4.13 实测普通事务和两阶段 XA 各跑带注释及无注释两组。日志均只保留标准化的 `` SAVEPOINT `s` ``，未出现 ROLLBACK TO、RELEASE 或注释，第二行不在行事件中。各组只收到第一行，普通事务在 XID 确认，XA 在 COMMIT 确认。

若操作成功且仅保留 id=7 的行事件，预期只在提交时交付 id=7，保存点不单独确认。若日志保留注释且现有分类无法识别，记录原始样本并停在上次确认处，不猜测事务边界。暂不依据客户端输入扩展匹配规则。

#### S39　管理操作与消费确认

从 P0、表 `t(id INT)` 和一笔已持久化的待决 XA 开始，各分支独立执行。重置成功的用例假设允许重新采集。

| 操作 | 预期 |
|---|---|
| `reset()` 采集到 P1，随后以 RESUME 订阅 | 返回 P1，旧积压和本地待决记录均已放弃，只交付 P1 后的标记事务 |
| 采集新结构失败，或重建 SQLite 过程中写入失败 | 重新打开后仍有 P0、原结构和原待决 XA |
| `clear()` 后查询本地并尝试 RESUME | 断点为 `null`，待决列表为 `[]`，RESUME 报 `NOT_FOUND` |
| 另用不兼容版本的断点，先 RESUME 再 `reset()` | 续读失败且不改写旧格式。重置成功后只保留当前格式，无历史迁移 |
| 回调主动过滤并返回 `false`，或在回调中调用 `stop()` 后正常返回 | 两者都确认本笔。请求停止时不交付下一笔 |
| DDL 回调抛异常，重新从同一断点消费 | 重试仍基于原列序，成功后只提交一次结构变化 |

<a id="continuity"></a>

#### S40　实时日志缺少物理事件

使用 [MySQL 8.0 CRC32 样本](tests/fixtures/binlog/mysql80-crc32.hex) 中的 `cdc_test.probe`。从位置 157 开始，建表在 384 确认。下一笔依次结束于 463、542、605、649、680，对应匿名 GTID、BEGIN、TABLE_MAP、WRITE_ROWS 和 XID。最后一笔删表结束于 895。

| 独立输入 | 预期 |
|---|---|
| 完整日志 | 按顺序交付 CREATE、INSERT、DROP，最终位点 895 |
| 移除第 8 条 WRITE_ROWS，保留其余原始字节及 CRC | 读到 XID 时发现起始位置 649 与已读位置 605 不符。仅交付 CREATE，SQLite 仍为 384 且保留 probe，不能越过断档交付 DROP |
| 重复 TABLE_MAP，或在缺行处插入报告位置 649 的心跳 | 同样停止，不能以心跳填补缺口 |
| 从故障后的 384 重放完整后续日志 | 依次交付 INSERT 和 DROP，最终位点及摘要与完整组一致 |

#### S41　三种入口的连续性

对 S40 的缺行输入分别读取原始事件、具名行和事务。三者都应报 `HISTORY_MISMATCH`。原始入口最后一个有效物理事件为 TABLE_MAP，具名行入口无行，事务入口只交付已完成的建表。前两个入口不推进消费断点。另验证完整轮转、真实 ROTATE 前断档、无依据的模拟轮转及目标文件头异常。完成轮转时只有订阅可确认新文件位置 4，恢复后从格式描述之后继续。

#### S42　多对改名和后续 ALTER

建立 `a(id, left_v)` 和 `b(id, right_v)`，执行 `RENAME TABLE a TO tmp, b TO a, tmp TO b`。预期只有一条 DDL，表名为空，变更列表按原顺序包含三对改名。每一对的前后定义相同。确认并重开 SQLite 后仅有 `a(id, right_v)` 和 `b(id, left_v)`。再执行 `ALTER TABLE b ADD score INT, RENAME TO c`，预期原表 b，目标 c，后续 c 的有序列为 `id, left_v, score`。任一步失败都不能发布中间名称。

#### S43　纯行事务与混合事务

一笔事务插入 10 万行，主键依次为 1 至 100000。预期一次回调，`isDdl()` 为 false，结构无写入。另用一笔建表并插入两行的事务，预期 `isDdl()` 为 true，有序事件为 DDL、INSERT、INSERT，后两行 id 为 7、8。回调失败时表与位点均不发布，重试成功只写一次该表结构。

#### S44　普通断点和 XA 的历史结构

沿用 [S37](#binary-members) 的二进制成员和行值，使用 `PRIMARY KEY(s,e)`、InnoDB 和 `utf8mb4_bin`。对照 DDL 确认后重开的 SQLite 列定义与 XA 结束段回调中的历史列定义，逐项比较列序、成员、排序规则、索引和引擎。准备段持久化后重启，预期成员原始字节、行值及主键顺序均保持一致，待决记录只在确认结束段后删除。

另建 `t(id INT, v INT)`，准备段只含 `id=7`。严格模式在收到行时停止，准备段不落盘。允许部分镜像后重放并持久化准备段，再切回严格模式恢复，预期拒绝交付并保留待决记录和准备位点。再次允许部分镜像后重试结束段，预期交付 `['id' => 7]`，不补 `v`，回调确认后清除该分支。

<a id="binary-convert"></a>

#### S45　ENUM、SET 转为 binary 后的历史映射

在 8.0、8.4 的 MINIMAL 和 FULL 下分别执行。源端写入连接使用 utf8mb4，成员用十六进制明确指定列编码。

```sql
CREATE TABLE t (id INT PRIMARY KEY,
  e ENUM(X'61', X'E9') CHARACTER SET latin1,
  s SET(X'61', X'C3A9') CHARACTER SET latin1);
INSERT INTO t VALUES (1,2,3);
ALTER TABLE t CONVERT TO CHARACTER SET binary;
INSERT INTO t VALUES (2,2,3);
SELECT id, HEX(e), HEX(s) FROM t ORDER BY id;
```

- 从 ALTER 前的断点读取。第一行的 ENUM 为 `é`，SET 的 UTF-8 字节为 `612cc383c2a9`（latin1 的 `c3` 和 `a9` 分别解码）。记录转换后的 SQL 结果、字典和 FULL 成员。两个版本均保留 latin1 字节，第二行应返回 `e9`、`612cc3a9`，不能把内存中的 UTF-8 文本直接标为 binary。
- 确认 ALTER 后重开 SQLite 再读第二行，并与转换后重新采集的结构比较。另用 utf8mb4 的 `c3a9` 和已为 binary 的列作对照，不能二次转码。修复前在 8.0.46 MINIMAL 回调中复现错误值 `c3a9`、`612cc383c2a9`。修复后两版、两种元数据模式均与源端一致。
- 反例将 SET 第二个成员换成 `X'E9'`，两版本均在 ALTER 时报 3507。保留原表定义，不把未产生的 DDL 加入回放。
- 离线反例使用 `e ENUM(X'e9') CHARACTER SET latin1` 和 `s SET(X'93fa') CHARACTER SET cp932`。当前不支持仅从 cp932 文本反推原始字节，须在交付 DDL 前停止。原断点与结构保持不变，不能在 MINIMAL 下猜成员，在 FULL 下依靠后续不匹配才发现错误。

<a id="bit-members"></a>

#### S46　ENUM、SET 位字面量与历史结构

```sql
CREATE TABLE bits (
  id INT PRIMARY KEY,
  e ENUM(B'1100001',0b01100010) CHARACTER SET binary,
  s SET(b'0000000001100001',0b01100010) CHARACTER SET binary
);
INSERT INTO bits VALUES (1,1,3);
```

- 位串从右到左每八位构成一个字节，左端不足八位补零，保留显式前导零字节。上例的 ENUM 成员为 `61`、`62`，SET 为 `0061`、`62`。按数值写入后，`HEX(e)` 为 `61`、`HEX(s)` 为 `00612C62`。
- 从建表前的 P0 读到 DDL，确认后重启，再读取 INSERT。MINIMAL 和 FULL 的具名行都应与源表相同。重新采集与 DDL 演进的成员、顺序相同。另测超过 64 位的成员、字符集转换及 ALTER 修改成员。
- 成员使用 MySQL 的 `text_string` 语法。字符集引导符、N 前缀、相邻字符串拼接不能直接套用 DEFAULT 的规则。已识别的目标 DDL 解析失败仍停止，保留原断点。

<a id="field-regression"></a>

#### S47　浮点值在解码、暂存和恢复后保持一致

在独立测试进程或测试结束后还原配置，分别设 `serialize_precision=-1、14、6`。组件运行期间不得改变 PHP 配置。以同一个二进制 DOUBLE `1.2345678901234567` 为例，旧实现配置为 14 时 JSON 和 XA 恢复值均缩短为 `1.2345678901235`。

- JSON DOUBLE 必须生成合法数字，读回后与解码出的双精度数逐位一致。`1.0`、`-0.0` 保留浮点形式，JSON 整数和定点数沿用原有表示。非有限值停止解码。
- 普通事务与两阶段 XA 对相同 FLOAT、DOUBLE 镜像给出相同的 PHP float。按 IEEE 754 字节比较正负零、极小值和高精度小数。仅要求保留源端实际存入的精度。前后镜像分别校验，SQL NULL 及缺列保持原样。
- XA 载荷使用当前格式 v2。读取时发现版本不匹配，报 `INVALID_XA` 并保留断点。

#### S48　字段宽度与位图边界

| 输入 | 断言 |
|---|---|
| DECIMAL(p,s)，p 从 1 至 65，s 从 0 至 min(p,30)，共 1,580 组 | 正、负、零均按声明保留小数位。整数和小数部分分别按九位分组，后续字段不串位 |
| BIT(1..64)，有符号和无符号整数 | 最高位、全 1 和零按位宽解码，超过 PHP_INT_MAX 返回十进制字符串 |
| VARCHAR、VARBINARY 的最大字节数为 254、255、256、257，TEXT、BLOB 实际值跨 255 和 65,535 | 以字节确定前缀宽度，包含 NUL 的值逐字节相等，空串与 NULL 分开 |
| ENUM 255、256 个成员，SET 8、9、16、17、24、25、32、33、64 个成员 | 检查零值、首尾成员和跨字节组合，SET 按声明顺序输出 |
| 7、8、9、15、16、17、64、65、257 列 | 完整与稀疏 UPDATE 各自按出现的列计 NULL 位，下一行重新开始。缺列不生成键 |
| TIME、DATETIME、TIMESTAMP 的 0 至 6 位小数 | 负数借位、微秒、尾零、时间上下界和零日期不进位、不丢位 |

#### S49　上游字段用例

按已有 DDL 样本的提交固定 [Maxwell](https://github.com/zendesk/maxwell/tree/ee01abdf6463f1eeb887df60e72166bf6d6ede2c/src/test/resources/sql/json) 与 [Canal](https://github.com/alibaba/canal/blob/89ce385dd94a8d48bf5916ed914b8be67da2e172/dbsync/src/test/java/com/taobao/tddl/dbsync/binlog/JsonConversion_Json_ValueTest.java)。保留来源名和输入意图，以本 RFC 的 PHP 类型、字节和时间语义验收。Java 对象接口、输出插件和业务过滤不参与字段断言。

- 混合字符集以源端 HEX 对照，二进制定长补零，复合空间对象保留 SRID 和完整 WKB。空 SET 返回空字符串，SQL NULL 返回 null。
- JSON 检查转义键、大容器中的 3,000 个小数组、嵌套值和偏移边界。执行 JSON_SET 后按完整行镜像验证更新前后的文本。局部 JSON 事件仍不支持。
- 对 MySQL 8 实际拒绝的输入，区分离线构造值与源端可生成的事件。不能以改写后的样本代替原输入宣称实测通过。

**样本对应关系。** [字段数据集](tests/Support/FieldCases.php) 按上游测试名组织。可在多个列上并列验证的独立输入合并在同一行，保留变更顺序的场景按事务单独执行。Java 浮点到 SQL 的字符串格式不参与断言，整数溢出按 PHP 类型约定判断。Maxwell 的空 JSON 输入在本组件按损坏报文处理，只有有效的 JSON null 才解为文本 `null`。

| 来源 | 核对项与入口 |
|---|---|
| [Maxwell ColumnDefTest](https://github.com/zendesk/maxwell/blob/ee01abdf6463f1eeb887df60e72166bf6d6ede2c/src/test/java/com/zendesk/maxwell/schema/columndef/ColumnDefTest.java) | 有符号和无符号、不同编码、浮点、日期、微秒、BIT、二进制 JSON 对象。见 [FieldBoundaryTest](tests/Unit/FieldBoundaryTest.php)、[BinaryJsonTest](tests/Unit/BinaryJsonTest.php) 与 [UpstreamFieldTest](tests/Unit/UpstreamFieldTest.php) |
| Maxwell `test_bit`、`test_bignum`、`test_enum`、`test_set`、`test_blob` | BIT(8/16/24/64)、整数上限、枚举成员、空集合及二进制填充 |
| Maxwell `test_charsets`、`test_ucs2`、`test_latin1`、`test_column_case`、`test_case_insensitive` | 多字符集原始字节和列名大小写。库表大小写配置另测 |
| Maxwell `test_time`、`test_invalid_time`、`test_zero_created_at`、`test_json`、`test_gis` | 早期年份、部分零日期、JSON 列保持不变的 UPDATE、空间集合。空间字段额外检查 SRID 4326 |
| Maxwell `test_minimal`、`test_1j`、`test_create_like`、`test_create_select` | [HistoryTest](tests/Integration/HistoryTest.php) 验证稀疏更新及新增、删除列，[SubscribeTest](tests/Integration/SubscribeTest.php) 验证 LIKE 和查询建表后的 FLOAT 行值 |
| Canal `JsonConversion_Json_ValueTest`、[BaseLogFetcherTest](https://github.com/alibaba/canal/blob/89ce385dd94a8d48bf5916ed914b8be67da2e172/dbsync/src/test/java/com/taobao/tddl/dbsync/binlog/BaseLogFetcherTest.java) | 正则表达式键、嵌套小数组、越界长度、跨多行读取 UPDATE 两侧。上游超长参数按容器声明超过实际字节构造。外层四字节偏移由离线样本强制指定，实机容器布局由 MySQL 选择 |

[8.0 MINIMAL](tests/fixtures/binlog/upstream-80-minimal.json) 和 [8.4 FULL](tests/fixtures/binlog/upstream-84-full.json) 分别保存 20 组真实报文。每组按顺序保存三对 TABLE_MAP 和 ROWS，含 CRC32，值为完整事件的十六进制。每次插入一行实际值、一行主键外全 NULL，再改主键并删除。实机从字典加载结构，离线使用同一列定义重建结构，断言两条路径的结果。文件仅含隔离测试表的合成数据。

#### S50　字段生命周期

同一混合行依次通过直接解码、普通订阅、字段改名及重排后的恢复、XA PREPARE 后重新打开 SQLite 再 COMMIT 或 ROLLBACK。核对键名、顺序、PHP 类型、值、事务状态与确认位置。准备段不提前交付，终态确认后待决数为 0。源端按 MySQL 8.0、8.4 各运行 MINIMAL 和 FULL 元数据，保留可离线复用的真实事件样本。

<a id="sql-cases"></a>

### 逆向事件与 SQL 验收提案 · S51 至 S60

以下均为待实现的断言，不计入已有通过数。除特别说明，列按示例顺序定义。离线测试先独立断言事件序列、类型和镜像，再对每个事件调用 `toSql()`，核对模板、参数、纯文本及失败阶段。实机对照见 S60。

#### S51　插入与删除互逆

`shop.items(id INT PRIMARY KEY, note VARCHAR(8) NULL)` 插入 `(7, NULL)`。正向类型为 INSERT，参数是 `[7, null]`。反向类型为 DELETE，参数是 `[7]`。若同一行来自 DELETE，交换两项预期。

```sql
INSERT INTO `shop`.`items` (`id`, `note`) VALUES (?, ?)
DELETE FROM `shop`.`items` WHERE `id` = ?
```

另测一条多行 INSERT 同时插入 `(7,NULL)` 和 `(8,NULL)`。即使两行共享来源 SQL，也只生成两条单行语句，参数分别为 `[7,null]` 和 `[8,null]`。去掉主键且无唯一键后，`toBackEvents()` 仍返回两条 DELETE，before.id 依次为 8、7，after 均为 null。原 INSERT 仍能生成 SQL，逆向 DELETE 在调用 `toSql()` 时才报 `NO_LOCATOR`。

#### S52　更新联合主键

`shop.orders(tenant_id INT, id INT, amount DECIMAL(12,2), PRIMARY KEY(tenant_id,id))` 从 `(7,100,'100.00')` 变成 `(7,200,'150.00')`。逆向事件的 before 为 `(7,200,'150.00')`，after 为 `(7,100,'100.00')`。两次 `getChangedColumns()` 都返回 `['id','amount']`。两个事件的 SQL 模板相同。

```sql
UPDATE `shop`.`orders` SET `id` = ?, `amount` = CAST(? AS DECIMAL(12,2)) WHERE `tenant_id` = ? AND `id` = ?
```

正向参数为 `[200, '150.00', 7, 100]`，反向为 `[100, '100.00', 7, 200]`。反向纯文本必须定位新键，执行后 `(7,200)` 消失，`(7,100)` 的金额为 `100.00`，其他租户不变。

```sql
UPDATE `shop`.`orders` SET `id` = 100, `amount` = CAST('100.00' AS DECIMAL(12,2)) WHERE `tenant_id` = 7 AND `id` = 200
```

#### S53　唯一键选择与部分镜像

下表的 `toSql()` 作用于原事件，最后一列先调用所属事务的 `toBackEvents()`，成功后再测试逆向事件。

| 输入 | 原事件 SQL | 逆向结果 |
|---|---|---|
| 无主键，有 `UNIQUE(b,a)`，两列均为 NOT NULL，删除完整行 `a=1,b=2` | 条件按 b、a 排列，参数 `[2,1]` | INSERT 按列序绑定 `[1,2]` |
| 完整 DELETE 仅有普通索引、可空唯一键、前缀唯一键或函数唯一键 | 分别报 `NO_LOCATOR` | 均可生成逆向 INSERT |
| S51 表的 DELETE 只有 before.id=7 | 删除成功 | 逆向缺 note，报 `INCOMPLETE_IMAGE` |
| UPDATE 的 before 只有 id=7，after 有 id=7、note=NULL | 参数 `[null,7]` | 逆向缺旧 note，报 `INCOMPLETE_IMAGE` |
| before 有 id=7、note=NULL，after 只有 note='x' | 更新成功 | 逆向缺新 id，报 `INCOMPLETE_IMAGE`，不把 id 当成待写列 |
| 两侧都有 id=7，note 从 NULL 变成空串，另有一列两侧均未记录 | 只更新 note | 逆向仍缺同一列，变更列只有 note，参数 `[null,7]`，恢复后 `note IS NULL` 为 1 |

#### S54　列属性及历史结构

插入包含自增 id=42、不可见普通列 n=3、虚拟列 v 和存储生成列 g 的行，列清单只有 id、n，参数为 `[42,3]`。更新 n 时，若另有自动更新时间列 ts 且前后等值，必须包含自赋值 `ts = ts`，不能额外绑定当前时间。若 ts 已变化，正反向分别绑定新旧时间。若更新 n 时两份镜像均缺 ts 且其余列集合相同，事件可逆，两次 `toSql()` 均报 `MISSING_VALUE`。没有可写变化时由 `toSql()` 报 `NO_WRITABLE_CHANGE`。

事件交付后再将 n 改名为 qty 并调整列序，旧事件仍生成 n，新事件使用 qty。XA 准备段恢复后的 SQL 与同一事件未重启时逐项相同。

#### S55　文本、二进制与占位符

列名包含问号和一个反引号时，保留问号并将内部反引号写两次。utf8mb4 值由问号、单引号、反斜线和 NUL 组成，参数为 `'3F275C00'`，模板表达式为 `CONVERT(UNHEX(?) USING utf8mb4)`，纯文本为 `CONVERT(UNHEX('3F275C00') USING utf8mb4)`。标识符中的问号不消耗参数。分别开启和关闭 `NO_BACKSLASH_ESCAPES`，回读 `HEX()` 均为 `3F275C00`。同一行另测 latin1 的 `E9`、BLOB 的 `00FF`、空串和 NULL，不能相互替换。

#### S56　字段保真

- `BIGINT UNSIGNED` 和 `BIT(64)` 最大值均绑定 `'18446744073709551615'`，回读无符号十进制相同。`DECIMAL(12,4)` 的 `'12.3000'` 保留四位。低精度 PHP 配置下复用 S47 的有限浮点样本，比较相应宽度的浮点值。
- 使用[时区示例](#values)的行，按 UTC 恢复后时间戳与原行相同，DATETIME 的墙上时间不变。对 SQL NULL、JSON `null`、JSON 字符串 `"null"` 查询 `IS NULL` 和 `JSON_TYPE()`，结果依次为 `(1,NULL)`、`(0,'NULL')`、`(0,'STRING')`。
- `ENUM('春','秋')` 的秋写入序号 2，`SET('甲','乙','丙')` 的甲和丙写入掩码 5。不能唯一确定序号的空成员报 `UNSUPPORTED_VALUE`。SRID 0 的 POINT(1,2) 回读 SRID、WKB 相同，首版非零 SRID 报 `UNSUPPORTED_VALUE`。

#### S57　事务内逆序与失败范围

同一事务依次执行以下四步。只调用 `toBackEvents()`，先核对事件，不生成 SQL。表中元组为 `(id, name)`。

| 原下标与操作 | 逆向下标与操作 | 逆向 before | 逆向 after |
|---|---|---|---|
| 3 · D 删除 | 0 · INSERT | null | `(2,'李四')` |
| 2 · C 修改主键 1→2 | 1 · UPDATE | `(2,'李四')` | `(1,'李四')` |
| 1 · B 改名 | 2 · UPDATE | `(1,'李四')` | `(1,'张三')` |
| 0 · A 插入 | 3 · DELETE | `(1,'张三')` | null |

逐项断言新旧对象不同，库、表、时间戳和历史结构对应原事件。新事件 `getSql()` 均为 null。连续两次求逆结果等值，`getEvents()` 仍为 A、B、C、D，原始镜像和来源 SQL 不变。再将 B 的旧 name 从镜像中移除，整次逆向报 `INCOMPLETE_IMAGE`，原下标为 1，即使已处理 D、C 也不返回前缀。

#### S58　跨事务顺序、状态与位点

XA 分支 X 准备、普通事务 Y 提交、X 提交。准备阶段零回调，应用保存的交付次序为 Y、X，恢复时先遍历 X 的逆向事件，再遍历 Y 的逆向事件。每笔内部顺序由 `toBackEvents()` 确定。

对相同行镜像分别构造已提交与已回滚的事务，原始列表相同，显式求逆的结果也相同。检查状态、GTID、XA 标识及位点未变。回调内两种转换均不写 SQLite。分别让逆向异常和 SQL 生成异常离开回调，重启仍从 P0 重读。应用决定忽略并正常返回时，沿用原确认流程推进到 P1。

#### S59　DDL 边界

`ALTER TABLE items DROP COLUMN note` 的原事件 `toSql()` 返回 DDL，`sql` 与 `toPlainText()` 逐字等于日志原文，`parameters=[]`。纯 DDL 事务及建表 DDL 与写行事件混合的事务，`getEvents()` 均保留所有原始事件。两者调用 `toBackEvents()` 均报 `IRREVERSIBLE_DDL`，定位到原 DDL 下标，不返回任何逆向行。

#### S60　独立恢复库双向验证

在 Docker MySQL 8.0、8.4 分别准备同结构的初态 V1 和执行源事务后的 V2。每条路径从独立副本开始，库名保持一致，恢复连接使用 utf8mb4、UTC 和兼容的 SQL_MODE。参数化路径逐条 prepare、execute、close，文本路径逐条 rawQuery。每条路径使用同一批事件，按原事务划分执行。

| 起点 | 方向 | 执行方式 | 期望终态 |
|---|---|---|---|
| V1 | 按交付顺序取 `getEvents()`，逐条 `toSql()` | 参数化、纯文本各一次 | 两份均等于 V2 |
| V2 | 按交付逆序取 `toBackEvents()`，逐条 `toSql()` | 参数化、纯文本各一次 | 两份均等于 V1 |

至少包含两笔连续修改同一行的事务、一次主键变更、一次多行写入和一条未触及的对照行。按键核对行数、键集合、字段值及类型，字节列比较 HEX，JSON 比较逻辑值。两条路径互相一致且各自与源快照相同才通过。另测应用先收集一笔事务的所有 SQL，最后一条因无定位键失败，应用未执行任何写入。

<a id="baseline"></a>

## 4. 验证记录

<a id="field-results"></a>

### 734f6c7 字段验证

测试在提交 `734f6c7` 前的工作区执行。PHP 8.5.11、PHPUnit 10.5.67，单元测试 **2,719 项、14,354 次断言通过**。本轮新增 S47 至 S50 共 4 项，4 项通过。计分限于上述样本。配置 `serialize_precision=6`、`precision=5` 另跑 219 项离线测试、2,375 次断言通过。独立 Docker 恢复套件 2 项、54 次断言通过，包含待决 XA 跨文件恢复和进程强杀重启。

| MySQL | GTID | 元数据 | 集成用例 / 断言 | 低精度配置字段复测 | S12 万行回放 | V09 宽表与大字段 |
|---|---|---|---:|---:|---:|---:|
| 8.0.46 | OFF | MINIMAL | 1,665 / 48,704 | 91 / 664 | 163.7 ms | 284.5 ms |
| 8.0.46 | OFF | FULL | 1,665 / 48,704 | 91 / 664 | 151.5 ms | 274.6 ms |
| 8.4.13 | ON | MINIMAL | 1,665 / 48,705 | 91 / 664 | 159.8 ms | 286.9 ms |
| 8.4.13 | ON | FULL | 1,665 / 48,705 | 91 / 664 | 153.8 ms | 287.4 ms |

每组使用 ROW、CRC32、完整行镜像，部分镜像用例另设写入会话。低精度复测使用同样的两个 PHP 参数，与完整套件重叠。每组 S12 通过 10,108 次断言。[V09](tests/Workload/FieldVolumeTest.php) 通过 1,014 次断言，均交付 11 笔、1,001 行，PHP 进程峰值约 22 MiB。耗时包含订阅连接、历史检查、断言和 SQLite 确认，取自本机 Docker 单次执行，仅作回归参考。

- S47 的 `1.2345678901234567` 在三种配置下均精确往返。[FloatPrecisionTest](tests/Unit/FloatPrecisionTest.php) 另核对负零、非正规数、接近上限的值和部分镜像。旧版待决载荷报 `INVALID_XA`。
- S48 对 1,580 种 DECIMAL 定义分别写入正、负和零，合计 4,740 个值，按批次建表。BIT(1..64)、257 列宽表和时间上下界均在两版本实际写入。九组完整和稀疏 UPDATE 位图组合单独做离线验证。
- S49 离线回放 40 组共 240 个真实事件。两版 MySQL 中 gbk、big5、ujis 样本的 HEX 依次为 `8165`、`B9CFA7CEBD58`、`B2CF`。3,000 个小数组的 JSON 通过实机读写和人工指定外层大数组格式的离线测试。
- S50 在订阅起点后改名并移动 DOUBLE 列、执行 JSON_SET，再按标记事务停在已准备分支之后。重开后 COMMIT 和 ROLLBACK 均交付原始前后值，待决数为 0，确认位置等于终态结束位点。

### 534500f 验证

基线 `ad35060` 加本轮工作区变更。PHP 8.5.11、PHPUnit 10.5.67，单元套件 **2,578 项、12,267 次断言通过**。两个隔离的 Docker 实例均为 ROW、完整行镜像和 CRC32。每次切换元数据后重新连接，同一套集成测试按配置分别计数。

| MySQL | GTID | 元数据 | 集成用例 / 断言 | S12 万行回放 |
|---|---|---|---:|---:|
| 8.0.46 | OFF | MINIMAL | 1,592 / 48,168 | 159.5 ms |
| 8.0.46 | OFF | FULL | 1,592 / 48,168 | 146.8 ms |
| 8.4.13 | ON | MINIMAL | 1,592 / 48,169 | 152.3 ms |
| 8.4.13 | ON | FULL | 1,592 / 48,169 | 153.6 ms |

四组 [S12 回放](tests/Workload/ReplayTest.php) 分别通过 10,108 次断言。[独立恢复测试](tests/Docker/RecoveryTest.php) 另建 8.0 和 8.4 实例，2 项、54 次断言通过，覆盖历史替换、重启、待决 XA 和强杀恢复。S46 建表后的首行成员为 `61`、`00612C62`，ALTER 增加成员后重启读取第二行得到 `E9`、`0061`，结构演进和重新采集的列定义一致。空位串、72 位成员及 latin1 转换另有离线覆盖。

#### V01 与 V05 启动采样

Apple M4，本机 Docker，启动采样未启用 TLS 和协议压缩。以下各取一次，连接数与复制请求数来自源端 Connections 差值和通用查询日志。V01 用 8.0.46、FULL，对同一前缀计时至 `events()` 首个模拟 ROTATE，不含后续业务写入和回调。

| P0 与 P1 相同 | `ad35060` | 本轮 | 总连接数 | Binlog Dump 次数 |
|---|---:|---:|---:|---:|
| 1,049,050 | 36.16 ms | 19.26 ms | 3 → 2 | 2 → 1 |
| 134,258,461 | 1,350.38 ms | 681.42 ms | 3 → 2 | 2 → 1 |

另在 [HistoryTest](tests/Integration/HistoryTest.php) 验证初始落盘失败时不交付，排除冲突后可重试。直接 AUTO 订阅跳过起点前的 900000，只交付 900001，RESUME 后收到 900002。未测 1,024 MiB、实际网络字节数和所有入口的首笔回调延迟。

V05 用 8.4.13、MINIMAL，每表一个主键和一个普通索引。只计 `SchemaSnapshotReader::read()`，100、1,000、5,000 张表分别执行 100、1,000、5,000 次 SHOW CREATE TABLE，另各有 3 次批量查询，耗时 50.8、468.6、2,468.5 ms。另在 5,000 张表上用通用查询日志确认以下注入均发生在两次源端位点查询之间。

| 窗口内操作 | P0 → P1 | 实际结果 |
|---|---|---|
| 100 笔 INSERT | `binlog.000019:1999` → `30599` | 2 次 Binlog Dump，首回调约 2,496 ms，依次收到 id 1 至 100，最终确认 30599 |
| 1 条 ALTER | `binlog.000020:1999` → `2203` | 窗口检查失败，无新断点 |
| 1 次轮转 | `binlog.000021:1999` → `binlog.000022:1999` | 拒绝跨文件采集，无新断点 |

#### V07 与 V08 本地对照

[RowStreamTest](tests/Workload/RowStreamTest.php) 构造连续事件，核对每行主键、回调次数、最终位点和 SQLite 写入次数。按工作区与基线交替执行各三次，取中位数。包含构造流、解码、回调、SQLite WAL 和 `synchronous=FULL` 确认，SQLite 位于本机临时目录，未计网络及下游 I/O。

| 10 万行的拆分方式 | `ad35060` | 本轮 | 两组 PHP 峰值 |
|---|---:|---:|---:|
| 1 笔、100 个 WRITE_ROWS | 129.7 ms | 105.9 ms | 69.8 MiB |
| 1 笔、1,000 个 WRITE_ROWS | 132.5 ms | 109.3 ms | 69.9 MiB |
| 1 笔、10,000 个 WRITE_ROWS | 160.3 ms | 135.5 ms | 69.9 MiB |
| 10 万笔、每笔一行 | 5,217.4 ms | 4,862.1 ms | 9.9 MiB |

V07 按代码路径推导，严格检查从每行一次变为每个 ROWS 事件一次，未插桩计数。V08 每秒约 19,167 → 20,567 笔，另用 PDO 语句类单独计数，普通位点 UPDATE 预处理从 100,000 次降至 1 次，两组均独立确认 100,000 次。DDL 交替、写入失败重试、旧位点冲突和重开由 [SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php) 覆盖。所有耗时仅描述本机样本。

### ad35060 验证

基线 `67d1f5c`，含本轮工作区变更。PHP 8.5.11、PHPUnit 10.5.67，单元套件 **2,571 项、12,229 次断言通过**。使用两个隔离的 Docker 实例，均为 ROW、完整行镜像和 CRC32。每次切换 `binlog_row_metadata` 后重新建立连接，分别执行集成套件和独立的 [S12 回放](tests/Workload/ReplayTest.php)。各行是同一套用例在不同配置下的结果。

| MySQL | GTID | 元数据 | 集成用例 / 断言 | S12 回放耗时 |
|---|---|---|---:|---:|
| 8.0.46 | OFF | MINIMAL | 1,589 / 48,152 | 153.4 ms |
| 8.0.46 | OFF | FULL | 1,589 / 48,152 | 152.9 ms |
| 8.4.13 | ON | MINIMAL | 1,589 / 48,153 | 149.1 ms |
| 8.4.13 | ON | FULL | 1,589 / 48,153 | 151.0 ms |

[独立恢复测试](tests/Docker/RecoveryTest.php) 另建临时实例，8.0 使用 CRC32，8.4 开启 GTID 且关闭校验。共 2 项、54 次断言通过，覆盖历史替换、正常重启、待决 XA 跨文件恢复和强杀重启。S12 每组 1 项、10,108 次断言，均交付 100 笔 DML、1 笔 DDL、10,000 行。耗时为单次记录，不作为吞吐承诺。

### 上一轮离线回归

提交 `67d1f5c` 的离线记录，PHP 8.5.11、PHPUnit 10.5.67。运行 `php vendor/bin/phpunit --testsuite unit --no-progress --do-not-cache-result`，**2,566 个测试、12,194 个断言全部通过**。这次使用本地 SQLite、固定日志和构造的事件，未连接 MySQL。下表列出可复核的结果。

| 场景 | 实际结果 |
|---|---|
| S40、S41 | 重构前移除 WRITE_ROWS 后只交付 CREATE 和 DROP，位点仍到 895。修复后在 XID 处报 `HISTORY_MISMATCH`，位点保留在 384。恢复完整日志后依次交付 INSERT 和 DROP，位点 895，摘要与完整组一致。只读路径在历史跟踪与具名行解码层验证 |
| S42 | SQLite 重开后 a 的列为 `id, right_v`，b 的列为 `id, left_v`。后续改名后的 c 为 `id, left_v, score`，不存在 tmp |
| S43 | 逐行核对 1 至 100000，回调 1 次。SQLite 触发器记录到 0 次表结构写入。混合事务首次失败无写入，重试成功后结构插入 1 次 |
| S44 | MINIMAL 和带成员元数据的行事件均恢复原始字节。列顺序为 e、s，主键顺序为 s、e。严格模式拒绝不完整 XA 镜像，允许部分镜像后可重试 |
| 首次采集 | [字典样本](tests/Unit/SchemaSnapshotReaderTest.php) 按建表声明还原索引 z、a 及复合列顺序。字典与建表语句的索引算法冲突时停止。采集窗口拒绝带错误码的 BEGIN、保存点、运维和 XA 控制语句 |

### 首轮实测

基于 `91ac108` 之后的开发工作区，PHP 8.5.11、PHPUnit 10.5.67。首轮 S01 至 S12 按当时的契约共 **12/12** 通过。当时 S08 只交付 29 笔提交，未验证新增的 8 次回滚回调。S01 用真实日志固定采样位置验证窗口判定，未模拟并发写入压力。随后增加了 S13 和 S10 的摘要断言，并调整了历史事件头读取和文件位置 4 的分支。本轮已复验 S13、S10 和历史读取分支。S14 至 S20 为事后补充的验收分类。

| MySQL | GTID / 校验 / 元数据 | 集成用例 / 断言 | S12 回放耗时 | PHP 峰值 |
|---|---|---:|---:|---:|
| 8.0.46 | OFF / CRC32 / MINIMAL | 1,576 / 47,895 | 151.9 ms | 10 MiB |
| 8.4.13 | ON / NONE / MINIMAL，校验 CA | 1,576 / 47,902 | 150.5 ms | 10 MiB |
| 8.4.13 | ON / CRC32 / FULL，lower_case_table_names=1 | 1,576 / 47,903 | 145.4 ms | 10 MiB |

- 独立 Docker 重置与重启测试共 2 项、54 次断言。S12 每组单独执行 1 项、10,108 次断言。
- S12 在写入完成后开始计时，包含连接、摘要验证、逐行断言、SQLite 提交和两次断点重载。内存为含 PHPUnit 的 PHP 进程峰值。每组只有一次样本，未计入业务下游 I/O，不作为吞吐承诺。

<a id="capacity"></a>

## 5. 下一轮规模和故障验证

以下给出测量方法，已执行的范围和结果单列于验证记录。每组固定 MySQL 版本、GTID、元数据、校验方式、TLS、网络压缩和 SQLite 所在磁盘。记录实际字节数、每组重复次数、机器配置和回调工作量。先核对行、事务、表结构与位点，再比较延迟和容量。

| 编号 | 数据量和操作 | 必须满足的结果 | 额外记录 |
|---|---|---|---|
| V01 历史校验 | 同一文件内让已读前缀分别接近 1、128、1,024 MiB，各追加 1 笔标记事务再恢复。确保测量期间不轮转 | 第一笔业务回调只含标记事务，恢复前的历史行零交付 | 从 RESUME 到首回调的时间、传输字节数、峰值内存 |
| V02 普通大事务 | 固定 10 万行、每行 128 字节载荷，分别拆成 1、100、1,000 笔等量事务 | 三组主键集合和值相同，回调数分别为 1、100、1,000。中断后只能从完整边界重读 | 单笔组装峰值、回调时长、SQLite 确认延迟 |
| V03 XA 积压 | 分别准备 1、32、256 个分支，每支 100 行。穿插 1 笔普通事务后重启。偶数分支回滚，奇数分支逆序提交，编号从 1 开始 | 普通事务先交付，恢复后分别收到 1、16、128 笔 XA 提交及 0、16、128 笔 XA 回滚，每笔均有 100 行。应用过滤回滚后只写入提交行，最后待决数为 0 | 准备段总字节、SQLite 和 WAL 峰值、序列化及恢复内存 |
| V04 本地写入失败 | 使用限额临时卷，分别在 PREPARE、DDL 确认、XA COMMIT 或 XA ROLLBACK 确认时耗尽空间，释放空间后续读 | 写入失败不得留下部分更新。重开数据库后检查位点、列序、待决数，允许重试尚未确认的回调 | 错误原因、故障前后位点、重试次数 |
| V05 并发采集 | 分别采集 100、1,000、5,000 张表，记录有索引表数、SHOW CREATE TABLE 查询数。采集期间持续写入带递增 id 的行。另分两轮在确认的 P0 与 P1 之间分别注入 1 条 ALTER、1 次轮转 | 仅普通 DML 时不漏掉 P0 之后的行。含 DDL 或轮转时不发布新快照。若无法证明注入在窗口内则本次无效 | P0、P1、注入位置、首笔回调和采集耗时 |
| V06 Group Replication 兼容性 | 在隔离 MGR 集群采集 100 张表，分别在普通写入、视图切换时记录 P0 至 P1 的完整事件类型及位置 | 当前策略遇到窗口白名单外事件时拒绝发布，旧快照和待决 XA 不变。采集到真实样本后再评估哪些事件可安全接受 | 成员角色、源 UUID、是否实际出现 TRANSACTION_CONTEXT、VIEW_CHANGE、IGNORABLE、首次拒绝位置 |
| V07 行解码 | 同一笔 10 万行，按 100、1,000、10,000 个 WRITE_ROWS 事件拆分，主键为 1 至 100000 | 各交付一次，校验所有行的顺序与值。严格模式按事件检查列集合，UPDATE 分别检查两侧，NULL 位图仍逐行处理 | 事件数、耗时、峰值内存，分开记录校验次数的推导与实测 |
| V08 高频确认 | 10 万笔单行事务，复用一个本地写连接。另测 DDL 交替、确认失败及重开 | 每次成功仅推进一笔，旧位点冲突仍报错。无结构更新的 UPDATE 按写连接复用，重开后重新准备 | 成功确认次数、预处理次数、耗时和吞吐，区分本地确认和端到端 |
| V09 宽表与大字段 | 257 列，10 笔各 100 行，交替写入 NULL 和整数。另写一笔末列含 1 MiB 二进制值的事务 | 顺序交付 11 笔、1,001 行，逐列检查名称、值、NULL 和末列字节，最终位点等于最后一个事务结束位置 | 从 RESUME 到确认的耗时、PHP 峰值，记录元数据模式 |

### V01 的计量口径

每个数据量分别执行下列路径。用相同的已读前缀、相同的表结构，避免窗口内额外写入和日志轮转。记录复制命令次数、从文件头读取的物理事件字节数、实际网络流量和首笔回调延迟。用唯一主键 900001 的 INSERT 作为标记，在起点建立后追加。对 `reset()` 另在旧断点与新起点之间放入 id=900000，确认其被显式跳过。

| 路径 | 当前预计扫描次数 | 若起点前缀为 128 MiB，预计读取的历史事件量 |
|---|---:|---:|
| 独立 `initialize()` 创建快照，不接续消费 | 1 | 约 128 MiB，仅核对起点 |
| 任一流式入口，首次 AUTO 且 P0 = P1 | 1 | 约 128 MiB，复用正式连接 |
| 任一流式入口，首次 AUTO 且 P0 < P1 | 2 | 约 256 MiB 加采集窗口，仍从 P0 交付 |
| `reset()` 后以 RESUME 订阅 | 2 | 约 256 MiB |
| 已有有效断点，直接 RESUME 订阅 | 1 | 约 128 MiB |
| 独立初始化后再以 RESUME 订阅 | 合计 2 | 约 256 MiB |

`ad35060` 的首次 AUTO 两种情况都扫描两次。新路径不预读 P0 之后的第一笔，初始断点保存失败必须关闭正式流且不能交付。必须保持的结果是有消费的各组都只收到一次 id=900001，确认后重启不重发。协议头、TLS 和 zlib 会改变线上字节数，不能将两次逻辑扫描直接换算为两倍网络流量。采集窗口有并发写入时另按 V05 核对，不能因复用连接跳过 P0 到 P1 的数据。

### 集中验证入口

先审查状态转换和失败路径。方案稳定或需要规模验证时再运行以下命令。常规套件不包含独立 Docker 和回放目录。V01 至 V09 需要各自的测试准备。以下命令仅覆盖现有用例，新增的目标行为需补齐对应断言并单独记录结果。

```sh
# 离线解析、事务边界和 SQLite
vendor/bin/phpunit --testsuite unit
vendor/bin/phpunit --testsuite unit --filter 'Canal/|Maxwell/'

# V07、V08。本地构造 10 万行，使用临时 SQLite
php -d memory_limit=384M vendor/bin/phpunit tests/Workload/RowStreamTest.php

# S47 至 S49。强制低精度配置复查字段和 XA
php -d serialize_precision=6 -d precision=5 vendor/bin/phpunit --testsuite unit \
  --filter 'FieldBoundaryTest|UpstreamFieldTest|FloatPrecisionTest|RowDecoderTest|BinaryJsonTest|XaTest|BinaryMemberTest'

# 独立创建、重置、重启和销毁测试容器，不使用外部 CDC_TEST_PORT
vendor/bin/phpunit tests/Docker/RecoveryTest.php

# 预设 CDC_TEST_PORT、CDC_TEST_PASSWORD，需要验证 CA 时另设 CDC_TEST_CA_FILE
vendor/bin/phpunit --testsuite integration
php -d serialize_precision=6 -d precision=5 vendor/bin/phpunit --testsuite integration \
  --filter 'RowDecoderTest|MixedFieldsAcross|testMaxwell'
vendor/bin/phpunit tests/Workload/ReplayTest.php
vendor/bin/phpunit tests/Workload/FieldVolumeTest.php

# 单独复现 S01、S03、S05、S11 或 S13
vendor/bin/phpunit tests/Integration/HistoryTest.php
vendor/bin/phpunit tests/Integration/XaTest.php --filter testPartialXaImagesAreCheckedAtPrepareAndAfterRestart
```

真实写入用例只连接本机隔离实例，使用测试库 `cdc_test`。需要测试账号具备建删库表、读取复制流、轮转日志及检查 XA 等权限。集成用例还会校验协议压缩、制造锁等待和死锁。未设置端口时集成用例会跳过，不能记为通过。

<a id="open"></a>

## 6. 待决问题

以下事项尚未定稿，优先级表示讨论顺序。

| 优先级 | 当前风险 | 需要决定的事项 | 依据 |
|---|---|---|---|
| P0 | 首次采集时可能已有无法恢复的准备段 | 是否默认启用源端待决检查，如何处理额外权限和其他库的待决分支 | S16 |
| P1 | 大文件使首次回调变慢，完全相同的已读前缀不能证明源端未重建 | 是否引入额外的源端重建标识，先测量当前恢复成本 | S02、V01 |
| P1 | 大事务占用内存，长时间悬挂的分支占用磁盘 | 是否分段暂存，是否暴露待决字节数、最早准备时间及磁盘告警。不能按超时自动删除分支 | S08、V02 至 V04 |
| P1 | 采集后的新增级联外键可能导致下游缺行。新建表无来源且省略 ENGINE 时按 InnoDB 推导 | 是否要求显式声明其他引擎，是否在 DDL 演进阶段增加级联检查 | S11、S20 |
| P1 | 分区维护和清表会改变数据，结构快照无法表达所有影响 | 是否公开 `getDdlOperations()`，如何表示多子句、分区名及交换双方。保留原始 SQL 和一个 DDL 事件 | S26、S32 |
| P2 | Group Replication 下的首次采集尚未验证 | 取得实际事件样本再决定采集窗口规则，暂不整体放宽白名单 | V06 |
| P2 | 大量准备段清理后 SQLite 文件可能保留已分配空间 | 观察后续复用和 WAL 增长，再决定维护策略 | V03、V04 |

### 已确定的支持边界

- 单阶段 XA 依据带 `one_phase` 标志的 XA PREPARE 事件判断。对 QUERY 形式的 `XA COMMIT ... ONE PHASE`，取得目标版本的真实样本后再确定兼容规则。
- InnoDB、MyISAM 上不被引擎接受的 USING HASH 以实际字典和规范化建表结果为准。已有[启动用例](tests/Integration/BootstrapTest.php)预期 BTREE 且 `explicitAlgorithm=false`。不忽略真实的索引算法冲突。
- DDL 验收以[解析器的职责边界](#ddl-scope)为准。非法混合 EXCHANGE PARTITION 不列为兼容性缺陷。
- 版本注释沿用[词法用例](tests/Unit/Schema/LexerTest.php)。`/*!080034 INVISIBLE */` 在 8.0.46 留下 `4 INVISIBLE`，在 8.4.13 留下 `INVISIBLE`。不将 MODIFY 一概列为非法名称，也不为未经源端执行的重复改列语句扩展通用校验器。
- 非正读取超时由 mysqli 的 Deadline 拒绝，不能将无效超时解释为关闭心跳。

后续变更保留场景编号。先在本文件写明新的预期和反例，再把决定落到 [设计说明](design.md)、实现和 PHPUnit 用例中。实测记录注明提交或工作区版本，避免把旧结果沿用到新方案。
