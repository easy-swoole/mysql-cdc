# RFC 001　MySQL 增量订阅与故障恢复验收

**状态为开发草案。** 本文约定支持范围、验收输入、预期结果和支持边界。模块分工、状态转换和实现取舍见 [design.md](design.md)。已有实测只代表记录当时的工作区。

> **开发版使用 v11 断点和 v7 待决 XA 载荷，不迁移旧格式。** 通过 [setter 注册回调](#subscription-callbacks)，再调用 `subscribe()`。默认同源直接续读，启用 [GTID 模式](#failover)可切换到同一复制历史的其他节点。已实现手动 [SQLite 整理](#vacuum)和[独立视图变更组检查](#special-events)。见[结构演进与订阅边界验证](#evolution-results)和 [v11 验证记录](#primary-results)。

> **从 `acc59ad` 升级时的变化。** [历史结构](#schema-contract)只保留真实主键，不再探测和维护二级索引。无可用主键的 UPDATE 和 DELETE 需要调用方[显式指定定位列](#locator)。v10 断点及 v6 XA 载荷不兼容。不能用重置代替旧断点续读，重新建点前应先对齐下游与起点，并处理待决分支。

[三阶段实现](#roadmap) · [支持范围](#scope) · [历史结构与主键](#schema-contract) · [启动与清空](#startup) · [订阅回调](#subscription-callbacks) · [特殊 Binlog 事件](#special-events) · [直接续读](#direct-resume) · [GTID Set 与主备切换](#failover) · [切换验收](#failover-cases) · [表匹配和扩展事件](#extended) · [兼容性验证入口](#compatibility-cli) · [SQLite 空间回收](#vacuum) · [DDL 解析边界](#ddl-scope) · [字段值](#values) · [改表与分区](#ddl-examples) · [回滚交付](#rollback) · [断点策略](#checkpoint-policy) · [断线重连](#disconnect) · [运行状态与限制](#runtime) · [事务时间与指标](#metrics) · [逆向事件与 SQL](#sql-replay) · [逆向与 SQL 验收](#sql-cases) · [故障定位](#diagnosis) · [场景矩阵](#scenarios) · [新增验收](#review-cases) · [验证进度](#verification) · [实测记录](#baseline) · [规模验证](#capacity) · [设计边界](#open)

**阅读约定**　示例中的 P0、P1 等代表同一段日志中可恢复的文件和下一读取位置。除非另有说明，各例独立，订阅库为 `shop`，表使用 InnoDB，行镜像为 FULL。每个示例给出应断言的结果。第 3 节的预期是验收标准，当前实现与验证进度见[状态表](#verification)。已执行的测试单列在第 4 节。

<a id="scope"></a>

## 1. 对调用方的约定

**验收目标**　同一订阅从最后确认的文件位置恢复后，按 binlog 中最终结束段的顺序交付订阅库事务。每行的列名、列序和值都对应事件发生时的结构。在源端日志历史连续的前提下，发现事件断档或无法可靠演进结构时，停止并保留最后可恢复的状态。

| 项目 | 当前范围 | 使用边界 |
|---|---|---|
| 环境 | MySQL 8.0、8.4，PHP ≥ 8.1、Swoole ≥ 5.1、PDO SQLite，依赖见 [composer.json](composer.json) | 已运行的具体组合见第 4 节，未覆盖所有小版本 |
| 复制 | ROW，CRC32 或 NONE，允许网络 zlib 和 TLS | [事务压缩及 PARTIAL_JSON](#extended) 按实际事件解码。写入端会话设置也会影响日志 |
| 表映射 | `binlog_row_metadata=MINIMAL` 或 `FULL` | 前者依赖连续的历史结构。后者额外核对日志提供的列名和成员 |
| 行数据 | 默认要求 `binlog_row_image=FULL`，订阅还检查实际镜像 | 显式允许部分镜像后缺列仍缺失，不能据此还原完整的旧行 |
| 结构 | 支持库表创建、删除、改名、增删改列、重排及主键演进 | 相关 DDL 必须记入日志，非 ASCII DDL 须使用 UTF-8 写入会话。跨订阅库迁表或缺少历史源表的 LIKE 停止 |
| 事务 | 匿名、普通和带标签 GTID，普通事务、单阶段和两阶段 XA | 以文件和下一读取位置恢复。GTID 可用于下游去重。跨节点续读见[主备切换](#failover) |
| 消费 | 单库、单复制连接、串行消费。同一 SQLite 路径同时只允许一个消费者 | 只交付首次采集起点以后的增量。无存量数据搬迁、任意历史回退或跨机选主 |

### 单库单连接消费

**一个 `MysqlCdc` 实例只订阅一个数据库，同一时刻最多使用一条复制连接消费 binlog。** `subscribe()` 在调用方当前执行流程中顺序读取、解码和交付事务。上一笔回调正常返回后才可交付下一笔。回调阻塞期间，组件不会另起协程继续消费。

- 组件不创建消费定时器、后台调度器或并行消费任务。心跳由 MySQL 通过当前复制连接发送。消费循环在处理事件或心跳时检查[断点刷新条件](#checkpoint-policy)。
- 重连和[主备切换](#failover)先释放原复制连接，再按顺序尝试新连接。健康期间不消费备用节点的日志。初始表结构采集和源端检查使用的临时查询连接不参与持续消费。
- 多库订阅由调用方分别创建 `Config` 和 `MysqlCdc`，为每个实例分配独立的 `serverId` 和 `sqlitePath`，可共用 `tempDir`。并行运行、进程或协程管理、定时任务和下游调度均由调用方实现。跨库事务按各库投影分别交付，各实例独立确认、重试和停止，不提供跨实例原子确认、全局顺序或统一去重。

<a id="schema-contract"></a>

### 历史结构与主键

Schema 维护按位点解码、识别事务行为及生成 SQL 所需的历史定义。表过滤只限制交付，采集和演进仍覆盖订阅库所有基表。

| 范围 | 契约 |
|---|---|
| 行映射 | 保留列名和顺序、类型和精度、字符集和排序规则、ENUM/SET 有序成员、可空性、生成列、不可见列、自增和自动更新时间等列属性。保留库表默认排序规则、名称大小写规则和存储引擎 |
| 主键 | 保留真实 PRIMARY 的有序成员、前缀长度和方向，包括 MySQL 自动生成的不可见主键（GIPK）。`Table::getPrimaryKey()` 返回有序列名，无主键返回 `[]`。是否可用于 SQL 另按[定位规则](#locator)判断 |
| 二级索引 | 识别普通、唯一、函数、全文、空间索引及其相关语法。不维护索引目录、算法、自动名称、外键支持索引来源或覆盖淘汰关系。移除 `Table::indexes()`、`Table::getIndexes()`、`Column::$key` 和列数组的 `COLUMN_KEY`。有序主键成员见 `Table::$primaryKey` |
| 外键 | 保留 `setCheckCascadingForeignKeys(true)` 的采集及增量检查。是否可能缺失级联行事件与外键由哪个索引支持无关 |

**采集。** 首次建点、`reset()`（含指定 GTID）和 `syncSchema()` 每次采集只用一条字典查询连接。批量读取 `COLUMNS` 与 `TABLES`、库默认排序规则和以下主键清单。按表名和键内序号组装，`SUB_PART` 标识前缀，`COLLATION` 的 D 标识降序。`COLUMN_KEY=PRI` 可能来自非空唯一键，也不能说明联合主键顺序。保留采集会话的 GIPK 可见性设置。

```sql
SELECT TABLE_NAME, COLUMN_NAME, SEQ_IN_INDEX, SUB_PART, COLLATION
FROM information_schema.STATISTICS
WHERE TABLE_SCHEMA = DATABASE() AND INDEX_NAME = 'PRIMARY'
ORDER BY TABLE_NAME, SEQ_IN_INDEX;
```

不执行逐表 `SHOW CREATE TABLE`，不派生字典查询协程或辅助连接，移除 `setDetectImplicitIndexes` 及临时表探测。源身份、位点、可选级联检查、GTID 基线和采集窗口的验证照常执行。字典查询连接与窗口核验所用的复制流分别计数。普通续读、重连、换源和跳转沿用历史结构，不读取当前字典补历史。

**演进。** 按日志顺序应用列和主键变更，覆盖内联定义、联合键、删键换键、改名、同名重建、重排及 `CREATE TABLE ... LIKE`。同一条 ALTER 中逐项识别二级索引子句，继续处理其余列、主键、表属性及外键操作。纯二级索引 DDL 仍按现有过滤和事务规则交付原文及操作对象，回调成功后立即合并确认进度，无需改写表定义或结构头。跳转时这类 DDL 不触发结构复制。见 [S364 至 S366](#evolution-cases)。无法可靠确定字段或主键时停止，不跳过后推进。

**恢复。** 断点、待决 XA 准备段及大事务文件使用一致的历史结构定义。DDL 确认时原子发布位点与结构，刷新不得改写待决 XA 的历史定义。结构格式发生不兼容变更时同步更新断点和 XA 版本，拒绝旧格式，不迁移、不自动重置。调用方指定的 SQL 定位列不进快照。

### 责任边界

- 开发阶段只维护当前实现和当前存储格式。接口、内部逻辑及持久化格式允许直接调整，无需保留旧调用路径、兼容读取或数据迁移。恢复仍须按断点对应的历史表结构解码。
- 调用方按公开 API 和参数类型使用组件，为每个订阅配置独立的持久化路径和复制客户端 ID。一次只运行一个消费入口。调用顺序错误、直接组合内部类、手工修改 SQLite 的结果不在兼容保证内。调用方负责配置的类型和结构，包括布尔值 `gtidMode` 和备用地址列表 `standby`。组件不承诺拦截所有错误输入。
- 业务回调必须同步完成。调用方负责下游的事务、去重、重试和异步任务生命周期。CDC 忽略返回值，不执行返回的生成器，也不等待其他协程。回调抛出异常时本笔不确认。
- CDC 负责排他消费、核对源身份、断点范围与续读事件边界、按历史结构解码，并原子确认位点、结构与待决 XA。以下损坏样本用于验证故障发生后能否安全停止，组件不修补损坏的数据。
- SQLite 保存当前订阅续读所需的状态。调用方负责 SQLite 数据库的备份、迁移和归档。

<a id="ddl-scope"></a>

### DDL 解析器的职责边界

**组件的输入来自 MySQL binlog，DDL 解析器无需承担完整的 SQL 合法性检查职责。** 以源端实际写入 QUERY 事件的语句、默认库、版本和 SQL_MODE 为准。解析器负责识别受影响的对象、按顺序演进历史表结构，并保留影响下游数据的 DDL。单独调用 `SchemaRepository` 时也沿用这一输入前提。

| 输入 | 验收要求 |
|---|---|
| `ALTER TABLE shop.orders EXCHANGE PARTITION p0 WITH TABLE shop.staging` | 按 [S26](#review-cases) 判断双方归属。即使列定义不变，也要交付交换双方及分区名 |
| 手工拼接的 `ALTER TABLE t RENAME TO t2, EXCHANGE PARTITION p0 WITH TABLE u` | 属于源端不允许的混合语法。无需为它增加专门校验，不要求解析器接受或拒绝，也不计入支持率 |
| 源端已记录的语句，但 CDC 无法判定是否影响订阅数据、结构或事务边界 | 目标行为见 [S35](#query-cases)。在无法判定处停止，保留上次确认的位点、表结构和待决 XA。不得将其当作无关事件确认 |

[MySQL 分区交换规则](https://dev.mysql.com/doc/refman/8.4/en/partitioning-management-exchange.html) 限制与其他 ALTER 操作组合。此边界不影响合法的多子句 ALTER，也不放宽对事件完整性、QUERY 错误码、历史结构和事务边界的检查。

<a id="roadmap"></a>

### 三阶段实现与管理操作

三个阶段的主要入口均已接入，具体覆盖范围见[本轮验证](#architecture-results)。交叉验收见 [S81 至 S90](#review-xa)，扫描边界和补充回归见 [S91 至 S100](#scan-cases)。新增用例从 S61 起编号，沿用已有的 S51 至 S60，不按编号推断实施顺序。

| 阶段 | 解决的场景 | 验收范围 | 设计 |
|---|---|---|---|
| 一　启动与恢复 | 起点前已有 XA、人工校正结构、运行中新增级联外键、引擎判定 | [S61 至 S68](#phase1-cases)、S81 至 S83 | [缺失 XA 和结构刷新](design.md#phase1) |
| 二　事件与 SQL | 事务逆向、单条 SQL 的两种输出、DDL 对数据的影响 | [S51 至 S60](#sql-cases)、[S69 至 S72](#phase2-cases)、S84 至 S86 | [事件与 SQL](design.md#sql-design)、[DDL 操作](design.md#ddl-operations) |
| 三　指定 GTID 恢复 | 有断点时跳过部分积压，或在已知改表边界重新建立起点 | [S73 至 S79](#phase3-cases)、S87 至 S90 | [定位与原子发布](design.md#phase3) |

**操作成功后重新打开 SQLite，应看到下表所列的完整状态。** 管理方法独占同一订阅锁，返回时释放。发布前失败保留上一次提交的状态，无断点时不留下半份快照。所有管理操作都不触发业务回调。跳转可单独传入缺失 XA 的决策回调。

| 操作 | 下一读取位置 | 表结构 | 待决 XA |
|---|---|---|---|
| `initialize()`、`initialize(StartupMode::RESUME)` | 沿用现有 AUTO / RESUME 规则 | 首次采集或复用 | 续读时保留 |
| `syncSchema(): Checkpoint` | 保留原断点 | 人工重新采集 | 原样保留，含准备段历史结构 |
| `seekToGtid(string $gtid, ?callable $onMissingXa = null): Checkpoint` | 目标日志组开始处，包含目标 | 从已有断点演进至目标前 | 按跳过的日志演进 |
| `seekToPosition(string $file, int $position, ?callable $onMissingXa = null): Checkpoint` | 同源文件中的目标组起点，包含目标 | 与 seekToGtid 相同 | 按跳过的日志演进 |
| `reset(afterGtid: $gtid)` | 目标日志组结束后，排除目标 | 重新采集并验证适用性 | 放弃原待决记录 |
| `reset()` | 最新采集起点 | 重新采集 | 放弃原待决记录 |
| `forgetPendingXa(string $xid): void` | 不变 | 不变 | 只删除指定的本地准备记录，原样传入 `getPendingXaTransactions()` 的 xid 或 `getXaId()` 的返回值 |
| `clear()` | 无 | 无 | 无 |

#### 第一阶段　消费时处理缺失 XA

移除 `setCheckPendingXa()`。新建起点和重置不再执行 `XA RECOVER`，无需为此授予 `XA_RECOVER_ADMIN`。采集窗口仍须满足原有一致性要求。已有准备记录按原流程恢复。仅在 `subscribe()` 或两种跳转读到独立 XA COMMIT 或 ROLLBACK 且找不到相应准备记录时，才询问应用。示例仅允许跳过人工核准的那一个结束段。

```php
$cdc->setOnTransaction($consume)
    ->setOnMissingXa(static function (Transaction $end) use ($approvedXid, $approvedGtid): bool {
        return $end->getXaId() === $approvedXid
            && $end->getGtid() === $approvedGtid;
    })
    ->subscribe(StartupMode::RESUME);
```

订阅通过 `setOnMissingXa()` 注册决策，跳转只使用本次方法的 `onMissingXa` 参数。两者均可省略，授权彼此独立。传入的 Transaction 只有结束段信息，事件列表为空、准备 GTID 为 null。未提供或返回 false 时抛 `XA_NOT_FOUND`，回调异常原样上抛。只有严格返回布尔 true 才跳过该段。订阅立即确认，跳转只更新候选状态，整次成功后才发布。跳过可能永久放弃该分支的行，不能据此推断它只涉及外库。业务回调仍忽略返回值。损坏的准备记录不允许走此路径。

`syncSchema()` 供调用方已确认当前源结构适用于旧断点的场景使用。例如暂停写入并追平后，人工修正未写入日志的列名，再刷新结构。它不消费积压，也不越过一条待处理的 DDL。若旧位点后还有依赖旧列名的行，继续按历史结构续读。刷新校验源身份和采集窗口，不检查二级索引来源，调用方负责确认旧断点到采集窗口之间的结构适用性。开启 `setCheckCascadingForeignKeys(true)` 后，检查覆盖快照采集和实际新增约束的 DDL。中途开启后不追溯旧断点已有的约束。需要重新检查基线时，在上述前提成立后执行 `syncSchema()`。无来源的新表省略 ENGINE 约定为 InnoDB，其他引擎须显式声明。

#### 第二阶段　让下游直接识别 DDL 操作

`Event::getDdlOperations(): array` 返回 `list<DdlOperation>`。例如清空分区时，应用从操作列表得到表名、分区名和动作，从 `getSchemaChanges()` 得到结构，从 `getSql()` 得到原文。三者附在同一条 DDL 事件上。一次 DDL 不拆成多次回调，不合成行，也不因有操作列表而允许逆向。DML 的操作列表为空。事务逆向和单条 SQL 沿用[既定接口](#sql-replay)。

#### 第三阶段　选择目标之前或之后

下例为两种独立操作。G105 表示完整 GTID，数字简写仅用于下文示例。定位按实际日志组顺序及完整标识匹配，支持带标签的 GTID。匿名组可经过，不能作为 GTID 目标。输入为单个 `uuid[:tag]:gno`，标签与 UUID 按小写比较。非法格式抛 `InvalidArgumentException`。目标事件必须提供可验证的日志组长度 `transaction_length`。缺失长度或无法确认完整边界时停止，保留原状态。定位成功仍用文件、位置、结构和待决记录续读。

```php
// 已有断点，保留历史演进，下一次从 G105 这一组开始。
$checkpoint = $cdc->seekToGtid($g105);
```

```php
// 人工确认 G102 是要放弃的最后一组，重新采集结构。
$checkpoint = $cdc->reset(afterGtid: $g102);
$cdc->setOnTransaction($consume)->subscribe(StartupMode::RESUME);
```

`seekToGtid()` 只允许从已有断点向前读取。`reset(?string $afterGtid = null)` 允许无断点建立起点，也可替换原订阅。指定目标时须证明当前结构可用于目标结束处。操作开始时固定查找上限，不等待未来的 GTID。起点确定的是读取边界，外库组或 XA PREPARE 本身可能没有业务回调。首版不提供按任意历史 GTID 回退并重建旧版本结构的承诺。

<a id="startup"></a>

### 启动和清空

<a id="direct-resume"></a>

#### 从最后持久化的位点直接续读

本节描述默认文件模式和同一源的正常续读。启用 GTID Set 后，只有[跨节点订阅](#failover)按集合重新定位。

同一订阅的源端须保留从断点开始的连续 binlog。以 SQLite 最后成功提交的文件和**下一读取位置**为 C。恢复加载 C 对应的表结构和待决 XA，核对源 UUID、订阅库、大小写模式、文件存在性和位置范围。`initialize(RESUME)` 至此返回。已有断点的 AUTO、RESUME 和订阅重连都用同一规则，检查失败时保留原状态。

`events()`、`rows()` 和 `subscribe()` 打开复制流时直接从 C 请求。例如 C 为 `binlog.000123:943718400`，即从偏移 900 MiB 开始，起点前的日志读取量为 **0 字节**。取消逐事件历史摘要计算和断点摘要字段，不提供开关或头尾抽样。起始控制包、文件清单和结构查询单独计量。首次采集窗口、显式 GTID 定位和跳转仍检查各自需要的区间。见 [S28](#direct-cases)、[V01](#capacity) 与[设计说明](design.md#direct-resume)。

从 C 起，第一条及之后的物理事件必须紧接已验证位置。检查长度、适用的 CRC32 和轮转依据。断档、重叠、回退或无依据的轮转报 `HISTORY_MISMATCH`。错误事件及后续事件不能交付或确认。已返回的原始事件和行无法撤回。临时文件和 XA 载荷完整性检查保持不变。见 [S40、S41](#continuity)。

#### 停机与人工维护

| 源端和下游的状态 | 恢复约定 |
|---|---|
| 停机期间正常记录 DML 和 DDL，包括管理员执行的 ALTER | 从 C 的历史结构开始按日志顺序处理，保留待决 XA。不要预先拿最新结构覆盖旧结构 |
| 已追平且暂停写入，人工改表没有写入 binlog | 调用方确认当前结构适用于 C 及其后待读数据，才可用 `syncSchema()` 替换结构。C 和已有待决 XA 保持不变 |
| 恢复备份、重置或替换日志，或人工将下游补到另一位置 | 由维护方核对数据、结构、起点和跨起点 XA。原断点不再适用时，先对齐下游，再选择合适的起点。明确可放弃积压和待决记录时才用 `reset()` 重建 |

源 UUID、同名文件和合法偏移可能被复用，检查通过也无法证明日志从未替换。组件不承诺识别这种替换或核实人工补数结果，不自动跳过积压、刷新结构或重置。

<a id="subscription-callbacks"></a>

#### 注册订阅回调

在 `MysqlCdc` 实例上注册处理方法，调用 `subscribe()` 时只选择本次启动模式。最简写法为 `$cdc->setOnTransaction($consume)->subscribe();`。多个处理方法可以分别注册，也可以串联调用。

```php
$cdc->setOnTransaction($this->onTransaction(...))
    ->setOnMissingXa($this->onMissingXa(...))
    ->setOnDisconnect($this->onDisconnect(...))
    ->subscribe(StartupMode::RESUME);
```

| 公开签名 | 约定 |
|---|---|
| `setOnTransaction(callable $callback): static` | 必须注册。接收 `Transaction`，按结束段顺序串行交付。正常返回即处理完成，返回值忽略，异常中止本次订阅 |
| `setOnMissingXa(?callable $callback): static` | 可选。接收缺失准备记录的独立结束段 `Transaction`。仅严格返回 `true` 才允许跳过，默认报 `XA_NOT_FOUND` |
| `setOnDisconnect(?callable $callback): static` | 可选。接收 `DisconnectEvent`。默认传播原异常，支持[布尔决策](#disconnect)和 [ReconnectAction](#failover) |
| `subscribe(StartupMode $mode = StartupMode::AUTO): void` | 使用本次调用开始时注册的回调。缺少事务回调时抛 `LogicException`，在获取订阅锁、访问 SQLite 或连接 MySQL 前结束 |

每个 setter 返回当前实例。重复设置只保留最后一次注册，可选回调传 `null` 即清除。注册本身不启动订阅。一次 `subscribe()` 期间修改注册，只影响下一次显式调用。自动重连仍沿用本次开始时的三个回调。停止或抛错后保留实例上的最新注册，下一次省略模式仍为 AUTO。

注册仅对本实例的订阅生效。管理方法和只读入口无需注册，也不会调用这些回调。两种跳转单独接收本次跳转的缺失 XA 决策。开发阶段直接替换原订阅签名，调用示例与测试统一使用新入口。见[生命周期设计](design.md#subscription-callbacks)和 [S192 至 S197](#subscription-callback-cases)。

#### 启动模式与管理操作

`initialize()`、`subscribe()`、`events()`、`rows()` 的启动模式只有 `StartupMode::AUTO`（默认）和 `StartupMode::RESUME`。注册事务回调后可直接调用 `subscribe()`。需要单独建立或检查起点时调用 `initialize()`，它返回 `Checkpoint` 并释放订阅锁。`events()` 和 `rows()` 开始迭代时才启动，读取期间不确认进度。

| 操作 | 无断点 | 断点有效 | 断点无效或发现日志断档 |
|---|---|---|---|
| `AUTO` | 采集起点 | 续读 | 停止，保留原状态 |
| `RESUME` | `NOT_FOUND` | 续读 | 停止，保留原状态 |
| `reset(): Checkpoint` | 采集起点 | 重新采集 | 新采集成功后原子重建当前格式 |
| `clear(): void` | 无操作 | 清空本地订阅 | 无需解析旧快照，SQLite 文件本身须可写可用 |
| `vacuum(): void` | 整理已有文件，无文件时直接返回 | 回收 SQLite 空闲页，保留订阅状态 | 不解析或修复断点，仅整理可用的 SQLite 文件 |

**严格续读。** 整个 SQLite 文件遗失时，AUTO 会重新采集。需要把这种情况视为故障的常驻进程，应在首次部署时独立初始化，以后只用 RESUME。

```php
// 首次部署
$cdc->initialize();

// 每次启动消费进程
$cdc->setOnTransaction($consume)->subscribe(StartupMode::RESUME);
```

**主动放弃进度。** `reset()` 独立连接源端采集新起点，成功后返回新断点并释放锁。`clear()` 只清空本地订阅，保留 SQLite 文件和锁文件。两者都丢弃本地待决 XA，无需强制参数或二次确认。重置会跳过旧断点到新起点的积压。调用方自行决定是否允许放弃这些数据。

<a id="vacuum"></a>

#### SQLite 空间回收

由调用方决定是否以及何时执行 `$cdc->vacuum()`。例如大量 XA 分支结束后，可在订阅停止并释放锁的维护窗口调用。`clear()` 只清空订阅，`reset()` 只重建起点，两者和日常消费均不自动执行 `VACUUM`。

该操作只整理 `sqlitePath` 指向的 SQLite 数据库，不连接 MySQL，不清理 `tempDir`，不要求待决 XA 为空。方法无返回值，不承诺固定回收量。调用方负责预留维护空间。订阅锁冲突抛 `SubscriptionLockedException`，SQLite 执行失败报 `STORAGE_ERROR`。见[设计](design.md#vacuum)和 [S162](#vacuum-cases)。

#### 采集窗口示例

读取结构前 P0 为 `binlog.000007:1200`。采集期间先插入 id=1、金额=37，再更新金额为 38，两个事务结束位置分别为 1500 和 1800。采集后 P1 为 1800。位置为示意值，验收时从日志读取真实边界。

- 仅有这两笔普通行事务时，初始断点为 1200。回调依次收到 INSERT 金额 37、UPDATE 金额从 37 变为 38。第一笔确认后强杀，再启动只交付 UPDATE。
- 若采集期间还出现 ALTER 或轮转，此次采集失败。首次 AUTO 不留下新快照，`reset()` 不替换原断点、结构或待决 XA。
- 若本地文件完全丢失，RESUME 报 `NOT_FOUND`。若文件还在但源端已清理 binlog.000007，AUTO 和 RESUME 均报 `BINLOG_PURGED`。两种情况都不能当作已追平。

[Config](src/Config.php) 下列两个开关默认均为 `false`。

| 开关 | 开启后的行为 | 不覆盖的情形 |
|---|---|---|
| `setCheckCascadingForeignKeys(true)` | 采集时拒绝目标库已有的 CASCADE、SET NULL 外键，运行时拒绝订阅库新增此类外键 | 不补造缺失的级联行事件 |
| `setAllowPartialRowImages(true)` | 允许订阅交付部分列，缺列没有键，SQL NULL 有键且值为 null | 不填补缺失列。局部 JSON 差异仍需完整旧文档 |

<a id="special-events"></a>

#### 特殊 Binlog 事件的结构检查

已在两个版本的三节点单主集群中[采样验证](#v9-results)。组件只检查当前源发来的事件，无需配置 MGR 模式、查询成员列表或增加权限。节点切换沿用[主备切换设计](#failover)。

| 事件 | 结构检查行为 |
|---|---|
| `VIEW_CHANGE` | 采集窗口、正式订阅、完整行流及跳转演进共用独立视图组的边界检查。正式订阅按普通空事务确认，不触发业务回调 |
| `TRANSACTION_CONTEXT` | 取得真实复制流样本并验证格式和位置后，才允许对应的上下文通过。仍须检查所属事务的每个业务事件 |
| `IGNORABLE` 或未知事件 | 保持拒绝，不凭名称或可忽略标志推断结构安全 |

首次 AUTO 建点（含 `initialize()`、`subscribe()`、`events()` 和 `rows()`）、`reset()`、`reset(afterGtid)` 和 `syncSchema()` 共用此判断。原有的源身份、物理连续性、采集窗口及目标位置结构适用性检查仍生效。详见[设计](design.md#special-events)、[S186 至 S191](#special-event-cases)及 [V06](#special-event-workload)。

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

每个分支预期一次 DDL 回调、零条合成 DML。确认成功后位点到 P1，回调抛异常时仍为 P0。分区交换的 `getSchemaChanges()` 依次返回 orders 和 staging，两项的 `beforeDatabase` 与 `afterDatabase` 均为 shop，`partition` 分别为 `'p0'` 和 `null`。其他分区维护的具体动作可从 `getSql()` 读取。第二阶段拟用[结构化操作列表](design.md#ddl-operations)表达这些动作，见 [S69 至 S72](#phase2-cases)。

<a id="rollback"></a>

### 回滚事务的交付契约

`subscribe()` 对有订阅库事件且已知最终结果的事务统一回调，**不设回滚过滤开关**。调用方自行决定哪些事件用于同步、审计或忽略。接口定义和调用示例见 [设计第 4 节](design.md#transaction-status)。

- `getStatus()` 返回 `TransactionStatus::COMMITTED` 或 `TransactionStatus::ROLLED_BACK`。`isCommitted()` 和 `isRolledBack()` 对同一笔已交付事务恰有一个为真。普通提交、成功的 DDL 和单阶段 XA 提交均为 COMMITTED。
- `XA_PREPARE_LOG_EVENT` 的 `one_phase=1` 表示单阶段提交。有订阅事件时直接交付本段，`getPrepareGtid()` 为 `null`，不创建待决记录，也不触发 `onMissingXa`。
- 普通回滚保留 binlog 实际记录的行。本段 XA END 后匹配同一分支的直接回滚使用当前事务缓存中的行。两阶段 XA PREPARE 只暂存，独立的 COMMIT 或 ROLLBACK 恢复准备段后才交付。一次消费尝试中，每笔有订阅库事件的结束段回调一次，保留跨表、多语句的事件顺序和原始前后镜像。
- 以日志中的事务组为交付单位。客户端的一笔事务可能对应多个日志组，组件不跨组猜测合并。回滚状态不保证每行修改都已撤销。非事务表的修改可能保留，应用可依据事件发生时的 `getSchema()->engine` 决定如何处理。只同步已提交数据的应用可在回调中检查 `isRolledBack()` 后直接返回。
- 无日志记录的回滚不补造事件。普通空事务和已确认仅含外库事件的 XA 不触发业务回调。独立 XA 结束段缺失准备记录时默认停止，可通过决策回调[显式跳过](#phase1-cases)。准备记录损坏始终停止，两者都不能判定为空分支。`rows()` 和 `events()` 维持原有的逐行及原始事件语义。

### 如何判定交付正确

- 提交与回滚遵守相同的确认规则。主动过滤后直接返回或返回 `false` 都视为处理成功。抛异常终止本次订阅。回调中 `stop()` 后正常返回，仍确认本笔。只有本地写入成功才算确认。业务处理与本地确认之间发生中断，允许重新交付未确认事务。不得漏掉应交付的结束段或重发已确认的事务。
- 比较列序和值时保留类型，显式区分缺列、NULL、空串和二进制值。`isBeforeImageComplete()` 和 `isAfterImageComplete()` 对缺列及不适用的镜像都返回 false。UPDATE 的 `getChangedColumns()` 包含值不同及仅在后镜像出现的列，ENUM 和 SET 同时比较原始数值，浮点正负零按符号区分，旧值缺失时无法判定等值写入。

<a id="checkpoint-policy"></a>

### 普通事务的断点持久化

`subscribe()` 的业务回调始终按完整事务逐笔串行调用。正常返回表示处理完成，只有 SQLite 提交成功才成为可恢复的确认。`getCheckpoint()` 始终读取已提交状态。以下配置在订阅开始时生效，也支持用同名属性构造 Config。

**批量确认只合并 SQLite 写入。** 每次回调接收一笔完整的可交付事务。若要求可靠投递，调用方应在返回前完成下游写入或将事务交给可靠队列，失败时抛出异常。仅放入进程内数组就返回，可能在下游写入前确认位点。组件不提供批量交付、独立 ACK 或落盘前刷新钩子。

```php
$config->setCheckpointBatchSize(1000); // 默认 1，普通非空事务数
$config->setCheckpointInterval(1000);  // 默认 1000，毫秒
```

两项均为正整数。批量为 1 时逐笔确认普通业务事务。大于 1 时，数量达到上限或首笔等待达到刷新时间就合并确认。消费循环收到后续事件或心跳时才检查时间阈值。若回调耗时超过刷新间隔，组件不会在回调期间通过定时器提交本笔断点。普通回滚按相同规则计数。普通空事务独立计数，沿用 1,000 笔或 1 秒的规则。任一条件触发时一起保存最新完整边界。未特别指定的场景使用默认配置。

- 含 DDL 的事务、所有 XA 阶段、明确跳过的缺失 XA 结束段及已验证的轮转立即合并此前进度。结构变化和待决分支变化仍与对应位置原子提交。
- 正常停止刷新已处理进度。异常直接停止，不在清理时补写。重启可能重复交付上次落盘后已处理的事务，应用应按结束段 GTID 或同一历史内的事务位置去重。源端必须保留从持久化位置起所需的日志。
- `events()` 和 `rows()` 不确认消费进度。`seekToGtid()` 的工作库仅为结构、XA 和轮转等必要变化写入，纯 DML 无需更新工作库位点。目标复核成功后才发布正式断点。

见[设计](design.md#checkpoint-tracker)、[验收 S111 至 S120](#checkpoint-cases) 和[逐笔交付及提前合并 S300、S301](#contract-cases)。

<a id="disconnect"></a>

### 订阅断线与重连决策

通过 [`setOnDisconnect()`](#subscription-callbacks) 注册断线决策。仅订阅支持重连。`events()`、`rows()` 和独立管理操作仍将错误交给调用方。仅在已识别的源端断线与停止请求相遇时，优先停止，不调用断线回调、不重连、不补写批次。其余未提供断线回调的传输故障保留原异常及其前因。

```php
use EasySwoole\MysqlCdc\DisconnectEvent;
use Swoole\Coroutine;

$cdc->setOnTransaction($consume)
    ->setOnDisconnect(static function (DisconnectEvent $event): bool {
        if ($event->getAttempts() > 5) {
            return false;
        }
        Coroutine::sleep(min(10, 2 ** ($event->getAttempts() - 1)));
        return true;
    })
    ->subscribe();
```

- `getException()` 返回订阅原本会抛出的 Throwable。启动错误可能带有 mysqli 前因，可用 `getPrevious()` 继续查看。`getPhase()` 返回 DisconnectPhase 枚举，CONNECT 表示建连或握手，INITIALIZE 表示查询源信息、采集结构、核对断点或建立复制会话，SUBSCRIBE 表示正式续读。
- `getAttempts()` 从 1 开始累计连续故障。同源续读收到实际日志进展或正常心跳才清零，换源须成功处理首个完整组。仅连接、认证成功，或重放起始模拟轮转与格式描述，都不能重置次数。
- 仅源端传输中断、建连失败、网络读写超时或明确的服务端断连进入决策。常驻复制流收到源端 EOF 也按断开处理，有限扫描允许正常 EOF。认证拒绝、证书验证错误、协议损坏、历史不连续、日志缺失、DDL 或行解码异常、SQLite 故障和业务回调异常直接抛出。有固定终点的扫描只有心跳却无物理进度时仍按 S30 停止。
- 返回 `true` 或 `ReconnectAction::RETRY` 重试当前地址。`NEXT` 按[选源规则](#failover)选择候选，其他返回值抛出原异常。回调抛出的异常原样传播。回调内可自行等待、告警或设置重试上限。`stop()` 后正常返回优先结束订阅，不抢占用户回调或休眠。
- 决策前关闭失效连接，等待期间保留订阅锁。已处理但未持久化的批次不补写。每次重连重新加载已持久化的断点、结构及待决 XA，可能重放已返回的业务回调，详见[断点策略](#checkpoint-policy)。首次 AUTO 未建立断点前允许重新采集，此前的写入不保证交付。一旦读到或建立过断点，只能 RESUME。重连不能自动重置或跳过历史。默认文件模式禁止更换源 UUID。

设计见[订阅生命周期](design.md#reconnect)，验收见 [S121 至 S130](#disconnect-cases)。

<a id="failover"></a>

### GTID Set 与主备切换

**一份订阅状态，一条消费流。** 正常运行只连接当前节点。备用地址不建连接、不收心跳、不预读 binlog、不维护独立断点。只有连接候选节点时才检查其能否接续。数据库选主、旧主隔离和可用节点范围由部署方负责。CDC 切换读取来源，不提升备库，不回切刚恢复的旧主。

#### 配置与重连决策

```php
use EasySwoole\MysqlCdc\DisconnectEvent;
use EasySwoole\MysqlCdc\ReconnectAction;
use Swoole\Coroutine;

$config->setHost('mysql-a');
$config->setPort(3306);
$config->setGtidMode(true);
$config->setStandby([
    ['host' => 'mysql-b', 'port' => 3306],
    ['host' => 'mysql-c', 'port' => 3306],
]);

$cdc = new EasySwoole\MysqlCdc\MysqlCdc($config);
$cdc->setOnTransaction($consume)
    ->setOnDisconnect(static function (DisconnectEvent $event): ReconnectAction {
        if ($event->getAttempts() >= 6) {
            return ReconnectAction::STOP;
        }
        Coroutine::sleep(1);
        return $event->getAttempts() < 3
            ? ReconnectAction::RETRY
            : ReconnectAction::NEXT;
    })
    ->subscribe();
```

- `setGtidMode(false)` 为默认值，沿用文件位点和源 UUID 约束。`true` 开启集合持久化及跨节点订阅。备用地址默认空，按配置顺序排列，共用数据库、凭证、TLS 策略和复制客户端 `serverId`。每次连接都核对实际目标身份，启用 TLS 时沿用配置的证书校验策略。只有 GTID 模式使用备用列表。
- `subscribe()` 固定本次配置和注册回调，重连和换源沿用。首次从主地址开始。已有断点时优先使用上次确认的地址，若该地址已移出配置则从当前主地址开始。使用 VIP 或 Router 时可以只配一个地址。地址相同但 UUID 改变，仍必须通过跨节点检查。
- 可返回布尔值或 ReconnectAction。失败次数沿用 [S123](#disconnect-cases)，跨地址连续累计。`stop()` 优先，决策期间仍持有订阅锁。未提供回调、回调抛错及非传输故障沿用原规则。

| `onDisconnect` 返回值 | 行为 |
|---|---|
| `true` 或 `ReconnectAction::RETRY` | 重新连接当前地址，不访问列表中的其他地址 |
| `ReconnectAction::NEXT` | 关闭旧连接后按顺序尝试下一候选。当前轮没有其他候选时抛出原传输异常。没有后台轮询 |
| `false` 或 `ReconnectAction::STOP` | 结束重连并向调用方抛出原异常。主动正常退出仍使用 `stop()` |

`NEXT` 授权按顺序选源。只有在这次选源过程中遇到落后的候选，才继续检查下一候选。首次直连或 `RETRY` 遇到落后节点则报告差集并停止。候选的连接中断仍由 `onDisconnect` 决策。每轮从起始地址按列表顺序循环至多一遍，同源订阅收到正常心跳或物理进展后开始新一轮。换源时必须成功处理首个完整组后才重置连续失败次数和访问记录，详见 [S260 至 S262](#handoff-payload)。已明确要求 `RETRY` 的次数和等待时间由调用方控制。所有候选均落后时报告差集并停止，可在追平后重新订阅。日志缺失、源端身份矛盾、权限、协议或存储错误直接停止，禁止借切换掩盖。

#### 起点与交付

**首次建点和无参 `reset()` 沿用现有复制和表结构读取权限。** GTID 模式不要求 `BACKUP_ADMIN`，不查询 `performance_schema.log_status`。从状态查询中只取文件和位置 P0。采集表结构、取得 P1 并验证采集窗口后，再从 binlog 重建 P0 对应的集合 D0。状态查询返回的 `Executed_Gtid_Set` 和采集结束时的全局集合都不能代替 D0。

**D0 = P0 所在文件的 [PREVIOUS_GTIDS](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-lifecycle.html) ∪ 本文件内结束位置不晚于 P0 的所有完整日志组的 GTID。** 统计全实例日志，保留来源 UUID、标签和序号空洞。组尾恰好在 P0 的计入，从 P0 开始的留给正式流。有效空集允许建点。文件头集合缺失、无法解析或无法证明完整边界时停止，首次不留断点，重置保留旧状态。

每次成功建点只为重建 D0 扫描起始文件的 `[4, P0.position)` 一次，不读更早文件。即使 P0 等于 P1 也要重建。扫描仍需传输这段日志，但不解码历史行、不演进历史 DDL、不投递事务、不恢复起点前的 XA 载荷。已有断点的重启、重连和换源直接使用已保存的 D。详见[重建流程](design.md#gtid-baseline)和 [S181 至 S185](#gtid-baseline-cases)。

设 `D` 为 SQLite 最近一次提交时**已覆盖的 GTID 集合**。它包括起点以前明确不订阅的组、已确认组及显式管理操作越过的组。`lastGtid` 仍是最近一组的诊断值。`A:1-3:5` 保留序号 4 的空洞，不能用 `A:5` 推算集合。下文 A、B 等表示 UUID 的简写，连接节点的 UUID 与事务原始 UUID 分开记录。

| 入口或边界 | GTID 模式的预期行为 |
|---|---|
| 首次 AUTO、`initialize(AUTO)` 无断点、无参 `reset()` | 固定 P0，验证结构采集窗口后重建 D0。一次提交 P0、D0、对应结构和空待决集，窗口内写入留给正式流 |
| 已有断点的 `subscribe()`，包括进程重启 | 重新加载最后提交的 D、位点、历史结构和待决 XA。同 UUID 从原文件位置直接读，异 UUID 按下节检查并以 D 定位。禁止用目标最新结构覆盖历史结构 |
| 普通批次、外库组、空组、被过滤组、可见回滚 | 每个完整组都纳入已处理集合，按原确认策略落盘。无业务回调也要记录已覆盖的 GTID。断线丢弃未刷新的进度，允许重复交付 |
| DDL、XA 准备及终态 | 按各自 GTID 立即合并确认。结构、分支头和块的变化与 D、文件位置同事务提交。准备成功不提前交付，终态按原提交或回滚契约回调 |
| `seekToGtid(G)` 和 `reset(afterGtid: G)` | 前者只合入目标之前越过的组，保留对应待决集。后者精确构建截至目标结束的集合，清空旧待决集。找不到完整边界或无法构建集合时保留旧状态 |
| `syncSchema()`、`forgetPendingXa()`、`vacuum()`、`clear()` | 前三者保持 D 不变。`clear()` 连同订阅移除集合 |
| `events()`、`rows()`、独立 RESUME 及基于旧断点的管理操作 | 不自动切换节点，不把仅观察到的 GTID 写入断点。需要在异源继续时先由 `subscribe()` 完成接续 |

GTID 模式要求各节点开启 `gtid_mode=ON` 和 `log_replica_updates=ON`（8.0.26 之前读取 `log_slave_updates`），由部署方保证节点记录完整的上游日志。订阅日志中的未覆盖组必须紧随已覆盖前段，跨节点重排导致两者交错时不保证接续。匿名组、缺少可信集合、带标签集合无法无损传输时停止。文件模式仍接受匿名组。已存在的纯文件断点不能仅凭 `lastGtid` 或当前源端集合升级。模式不匹配须显式重新建点，沿用开发期不迁移旧格式的约定。

#### 切换前检查

仅支持调用方确认属于同一复制历史、保留相同提交顺序的单写拓扑。每个候选都要核对库名、大小写规则、复制参数和实际身份。令 `E` 为候选的 `@@GLOBAL.gtid_executed`，`P` 为 `@@GLOBAL.gtid_purged`。

| 条件 | 结果 |
|---|---|
| `P − D` 非空 | 候选已清理所需事务，优先报 `BINLOG_PURGED`，不跳到最新位置 |
| `D − E` 非空 | 候选缺少已确认历史，不能订阅。报告缺失的 UUID、标签和区间 |
| `P ⊆ D ⊆ E` 且其他检查通过 | 使用 `COM_BINLOG_DUMP_GTID` 提交 D。只请求尚未覆盖的组。`D = E` 时允许空闲等待，不能把候选末尾直接当作已确认位点 |

候选通过检查后，实际收到的第一条未覆盖 GTID 确定新流的物理起点。只有首次确认完整组时，才原子发布新节点 UUID、地址、文件位置、D、结构和待决 XA。若此前进程退出，仍从旧断点重新判断。原节点与候选节点的字节偏移不能相互比较。

两项集合条件是准入检查，仍须处理复制命令被拒绝、检查后发生清理等实际结果。不会把旧主的文件位置套到新主，不按时间戳回退，也不向业务库写定位心跳。若旧主存在 CDC 尚未见到、也未复制到任何候选的事务，这两项检查无法发现丢失。分叉写入、复制过滤、相同 GTID 对应不同数据、未记录的结构变更及下游对账由部署方处理。[特殊 Binlog 事件兼容性](#special-events)按 V06 单独验证。

详见[实现设计](design.md#failover)、[验收用例](#failover-cases)和 [V10](#failover-workload)。

<a id="buffers"></a>

### 表过滤与事务缓存

```php
$config->setTables(['orders', 'order_items']);
$config->setExcludeTables(['order_items']);
$config->setTempDir('/data/cdc/tmp');
$config->setTransactionBufferBytes(8 * 1024 * 1024);
```

- `tables` 和 `excludeTables` 均为表名列表，默认空。精确包含与正则包含同时为空时选择全部，排除优先。按源库表名大小写规则精确匹配，可另配[正则](#extended)。订阅开始时固定配置，自动重连沿用。`events()` 输出原流，`rows()`、`subscribe()` 和两种跳转使用相同的行过滤规则。
- 订阅库全量采集结构、解析并交付 DDL。多表 DDL 和来源 SQL 保留原文，过滤不提供数据脱敏。按 TABLE_MAP 当时的名字选择行。被排除的行不解码、不计事件数，物理字节上限仍覆盖整组。普通纯过滤事务按空组确认。混合事务一次交付所有命中事件，回滚状态不变。
- XA 的交付范围在准备时确定。过滤后零行仍持久化准备记录。重启变更规则后旧分支按准备时的结果交付，即使该表已被排除。不会补回以前未收集的行。新规则从实际重读的断点生效，可能改变未落盘批次的重放结果。
- `tempDir` 留空或默认使用 `sys_get_temp_dir()`，使用已存在的本地可写目录。`transactionBufferBytes` 为正整数，默认 8 MiB，按事件估算开销决定何时转入临时文件。它与两个硬限制独立，不能限制单包、单行、单块、结构或应用持有对象的峰值。临时文件只在溢出时创建，读写失败抛 `TransactionBufferException`，不重连、不确认失败事务。文件由事件集合持有，释放最后引用后回收，不能用于恢复。
- 业务始终按完整事务同步回调。`getEvents()` 和 `toBackEvents()` 返回只读 `EventCollection`，支持重复 foreach、count、从 0 开始的下标读取。文件集合推荐顺序遍历。连续递增或递减的下标访问按块推进，任意跳读最坏仍需扫描整个集合。`hasEvents()` 和 `getEventCount()` 无需解码。需要 PHP 数组时显式 `iterator_to_array($events)`，其内存由调用方承担。
- 待决 XA 使用 SQLite 分块持久化。确认准备段之前写完全部块，终态回调之前校验完整分支。配置目录改变不会影响已有准备段。开发期无旧格式迁移。见[实现设计](design.md#buffers)与[验收](#buffer-cases)。
- 同一语句跨表、跨行块复用一次来源 SQL，独立语句即使文本相同也分别计入缓存。未记录 ROWS_QUERY 时行事件 getSql() 为 null。确认后由用户保留的集合仍可访问。[语句和文件生命周期](#lifecycle-cases)覆盖过滤、逆向读取及 XA 恢复。
- 普通事务的临时文件块和 SQLite 中的 XA 事件块均不压缩，不提供分块压缩开关。保留块校验和 XA 分支完整性校验。MySQL 网络协议压缩独立配置。
- 调用方负责临时目录和 SQLite 所在磁盘的容量规划、待决分支等待时长统计与告警。组件不按超时删除分支。空间耗尽时报告写入错误，保留最后成功提交的断点。资源占用与满盘恢复按 [V02 至 V04](#capacity) 验收。

<a id="runtime"></a>

### 轮转等待、重连分类与运行状态

**第一批。** 等待新文件头的心跳仍检查旧批次是否到期。到期时只能写入旧文件已处理的完整边界。心跳不能证明集合缺失，GTID 关闭也可能有空集合。业务批量大于 1 时，订阅请求的心跳上限为刷新间隔限制在 100 至 1,000 毫秒之间，再受读超时一半约束。默认逐笔仍为 1 秒，低于 100 毫秒的刷新间隔不保证空闲时准时触发。

| 故障 | 可交给 onDisconnect 的范围 |
|---|---|
| 1040 连接数耗尽 | 仅 CONNECT |
| 1053 关机、3169 会话被终止 | 按实际操作阶段报告。查询连接和复制连接的握手均属 CONNECT |
| 1317 查询中断 | 仅正式续读中的复制命令被中断。初始化查询被取消时直接停止 |
| 有限扫描 EOF | 达到目标即可正常结束。目标前的 EOF 单独不足以证明网络故障，仍报 HISTORY_MISMATCH。明确的传输故障走重连决策 |

**第二批。** `getState()` 返回当前实例的只读 SubscriptionState，不访问 SQLite。只有 subscribe 运行期间提供状态，退出后回到 IDLE，时间和位置为空、计数为 0。跨进程只查已提交的下一读取位置用 `getCheckpointPosition(): ?BinlogPosition`，需要完整结构和 GTID 集合时用 `getCheckpoint()`。不同源 UUID 的偏移不可比较，位点不变不能推断消费者离线。

| 方法 | 含义 |
|---|---|
| `getStatus()` | SubscriptionStatus 枚举，IDLE、CONNECTING、INITIALIZING、SUBSCRIBING、PROCESSING、RECONNECTING、STOPPING |
| `getLastHeartbeatTime()`、`getLastEventTime()`、`getLastTransactionTime()` | 本地 Unix 秒，分别为收到心跳、收到实际物理事件及完成事务处理的时间。未发生时为空，不用源端事件时间推测连接健康 |
| `getProcessedPosition()`、`getDurablePosition()` | 可空的 BinlogPosition，含 file、position。GTID 模式还提供 serverUuid，换源过程中两个位置可能属于不同节点，不能直接比较偏移。回调内不提前计入当前事务。断线后丢弃未落盘批次，等待时处理位置退回落盘位置 |
| `getPendingTransactionCount()` | 已处理未落盘的普通事务笔数，包含空事务，不含待决 XA |
| `getReconnectCount()`、`getReconnectAttempts()` | 本次订阅实际开始的重连总数及当前连续失败次数。回调决定重连前尚未计入下一轮 |

`Checkpoint::$gtidSet` 是已确认的规范化 GTID 集合字符串，空字符串表示有效空集。`Checkpoint::$sourceAddress` 为已确认地址，含 `host`、`port` 两个键。文件模式下这两个属性均为 `null`。换源成功后只有首次持久化才发布新地址、UUID 和对应位置。

`Checkpoint::$lastGtid` 对应落盘位置前最后一个完整日志组。XA 准备和终态分别取各自的 GTID，不能用准备标识代替结束标识。匿名组清空，心跳、轮转和结构刷新保留。首次快照及普通 reset 未知时为 null。`reset(afterGtid:)` 采用已核验目标，`seekToGtid()` 采用目标前最后一组，不提前登记目标。仅供诊断，不能推导已消费 GTID 集合或替代文件、历史、结构和 XA 恢复。

```php
$config->setMaxTransactionEvents(50000);      // 业务事件数
$config->setMaxTransactionBytes(32 * 1024 * 1024); // 单个日志组的物理字节
$config->setMaxInnerEventBytes(64 * 1024 * 1024); // 单个载荷内部事件，含事件头
$config->setMaxUncompressedTransactionBytes(256 * 1024 * 1024); // 单个载荷的累计展开字节
```

四项均为非负整数，默认 0 表示该项不限。前两项约束 subscribe 和两种 seek 的事务组装，包含 XA。事件数按命中的行变化和订阅库 DDL 计，一次 UPDATE 算一条。字节数从组起点至当前事件末尾，包含控制事件及同组外库字节，不含心跳。XA 准备和终态按各自物理组计算。等于上限允许，超过抛 `TransactionLimitException`，包含文件、组起点、限制名、阈值、比较值及可用 GTID。组头已给出有效的物理事务长度时提前检查，异常的 `declared=true` 表示 `actual` 取自声明，不能计作已接收字节。未提前拒绝的组仍逐事件检查实际跨度和组尾一致性，见 [S369](#evolution-cases)。不得交付半笔、跳过、重连或在异常退出时补写。调整限额后从最后断点重试。

`maxInnerEventBytes` 约束所有展开 TRANSACTION_PAYLOAD 的路径，包括订阅、跳转演进、rows()、采集窗口和 reset 结构检查。按每个内部事件独立核算，表过滤前生效。只读取物理事件或定位组头时不展开。同一组入口使用 `maxUncompressedTransactionBytes` 限制每个载荷的累计展开量，包含内部事件头及被过滤表。两项独立计量，不限制普通复制包、解压上下文或字段解码的内存。以上限额均无法保证进程不发生 OOM。

见[实现设计](design.md#runtime-design)、[验收 S131 至 S144](#runtime-cases)、[内部事件限额 S266、S267](#handoff-payload)和[累计展开限额 S288 至 S291](#boundary-cases)。

<a id="extended"></a>

### 表匹配、物理跳转和扩展事件

```php
$config->setTables(['users']);
$config->setTablePatterns(['/^orders_[0-9]{6}$/']);
$config->setExcludeTablePatterns(['/^orders_2024/']);
$cdc->seekToPosition('mysql-bin.000123', 5000);
```

- `tablePatterns` 和 `excludeTablePatterns` 是带分隔符的 PCRE 列表，默认空。对 TABLE_MAP 中按源端规则规范化的裸表名匹配，表达式本身不改写，大小写修饰符由调用者指定。精确与正则包含取并集，两者均空才默认全选。任一排除命中即排除。匹配失败须报错。未命中仍维护及交付订阅库 DDL，不按工具表名自动排除。新规则仅作用于新读入的行，已持久化 XA 沿用准备时的结果。
- 文件跳转要求同源已有断点。等于断点时原样返回。否则只接受当前日志清单范围内可验证完整长度的普通、匿名或带标签组起点。集合模式不允许匿名。禁止倒退、自动取整、跨源套用偏移或等待未来日志。成功后目标组留给下次读取，沿途结构、待决 XA 和集合一起发布。与 `seekToGtid` 共用锁和失败边界，不改变 `reset`。
- [事务压缩](https://dev.mysql.com/doc/refman/8.4/en/binary-log-transaction-compression.html)与网络压缩、本地缓存独立。ZSTD 要求安装提供 `zstd_uncompress_init()` 和 `zstd_uncompress_add()` 的[可选扩展](https://github.com/kjdev/php-ext-zstd)。启用压缩而缺少能力时明确失败。`events()` 保留物理事件，具名行、事务和采集窗口按内部事件解读。物理字节、事件数、跳转和确认只取外层，内部无独立位点。解压按块进行，未声明展开长度时仍核对帧尾。可用 `maxInnerEventBytes` 限制单个内部事件，仍需容纳整个外层复制包。未完成校验不交付事务、不推进该组。
- [PARTIAL_JSON](https://dev.mysql.com/doc/refman/8.4/en/replication-options-binary-log.html#sysvar_binlog_row_value_options) 按行区分完整值和差异，按序应用替换、插入、删除。交付普通 UPDATE 和完整 JSON 文本，沿用原有 SQL 和逆向事件规则。允许稀疏行也不能省略还原差异所需的旧文档。缺失、非法路径或损坏数据停止，不回查当前业务行。解码与 SQL 参数保留 JSON 内 DECIMAL 的文本精度。MySQL 将文本重新 CAST 为 JSON 时可能改变数值的内部类型和精度，不能保证原定点类型或尾零。
- 独立 `compatibility` PHPUnit 套件面向隔离实例。字符集按值、字节、字典和恢复检查。在线改表按建影子表、复制、交换、删除及续读检查。真实工具用例与模拟流程分别计数，未提供工具不能视作通过。应用负责指定影子表过滤规则，组件不合并复制产生的 DML。

见[实现设计](design.md#extended-design)、[验收 S236 至 S247](#extended-cases)和[运行兼容性套件](#compatibility-cli)。

<a id="metrics"></a>

### 事务时间与订阅指标

`Transaction::getTimestamp()` 保留结束事件头的 Unix 秒。新增元数据来自本物理组的普通、匿名或带标签 GTID 事件。时间遵循 [MySQL 提交时间定义](https://dev.mysql.com/doc/refman/8.4/en/replication-delayed.html)。日志未提供的信息返回 null，不查询源库补值。

| Transaction 方法 | 单位及语义 |
|---|---|
| `getOriginalCommitTimestamp()`、`getImmediateCommitTimestamp()` | Unix 微秒，分别为最初写入该组的源和本次读取节点的提交时间。协议省略相同的原始时间时两者相等，时间值 0 视为未知 |
| `getLastCommitted()`、`getSequenceNumber()` | 源端逻辑时钟，按原值返回 int 或超出 PHP 整数范围的十进制字符串，0 有效。不能作为跨文件的事务 ID |
| `getBinlogBytes()` | 本组结束位置减起始位置，包括组内控制事件和未订阅行。两阶段 XA 回调取结束段，准备段只提供历史行与 prepareGtid |

`$cdc->getState()` 直接提供下表方法。一次显式 subscribe 内累计，重连和换源不清零，重放按实际工作量再次计数。只读流、启动扫描、管理操作与应用自行生成的逆向集合不参与。订阅退出后返回空闲快照，计数为 0，最近时间、延迟和耗时为 null。已取出的快照保持不变。

| SubscriptionState 方法 | 口径 |
|---|---|
| `getLastSourceTimestamp()` | 最近处理完成组的 getTimestamp()，Unix 秒 |
| `getLastCommitTimestamp()`、`getLastTransactionLag()` | 最近完成组的原始提交时间和本地完成时刻减该时间的差值，均为微秒。若组头无可用时间，两项同时置 null。负值保留以提示时钟偏差 |
| `getReceivedEvents()`、`getReceivedBytes()` | 正式复制流初始格式描述之后收到的物理事件数及其解码前的原始 Binlog 字节总和，包含事件头和校验码。排除心跳、模拟轮转和网络封装，包含真实轮转、新文件头和外库事件 |
| `getProcessedTransactions()` | 完成处理的物理日志组数，含空组、回滚、XA 准备和结束段、明确跳过的缺失 XA。合并确认时包括已处理未落盘组 |
| `getDeliveredTransactions()`、`getDeliveredRows()` | 正常返回的业务回调次数及其 DML 事件数。UPDATE 算一行，DDL 算零行，回滚按实际交付计入 |
| `getCallbackDuration()`、`getCheckpointDuration()` | 最近一次成功业务回调、最近一次成功订阅位点写入的独立耗时，整数微秒。无新回调或无写入时保留上次采样 |
| `getSpilledTransactions()` | 已处理且事件集合使用匿名文件的物理组数。XA 准备和终态恢复若各自使用文件则各计一次 |

延迟只在组完成时采样，包含该组同步回调和当次必要写入。心跳、等待重连和后续批次刷新不会增加上个样本。该值不能直接推断当前积压行数。速率由同一次订阅的两份快照做差并除以实际采样间隔得到。

```php
$state = $cdc->getState();
$lagUs = $state->getLastTransactionLag();
$lagSeconds = $lagUs === null ? null : $lagUs / 1_000_000;
$rows = $state->getDeliveredRows();
```

回调内可从 Transaction 读取本组时间，状态只显示此前已完成组和已返回的回调。接收计数可能已包含当前组。业务回调抛错时不计交付。若回调已返回但同步确认失败，该回调已发生，失败组不计处理完成，断点保持原值。详见[指标验收](#metrics-cases)。

<a id="sql-replay"></a>

### 事务逆向事件与单条 SQL

**先选事件顺序，再决定如何处理每个事件。** `getEvents()` 已经提供原始事件。新增的 `toBackEvents()` 负责把一笔事务转换为可用于恢复的事件列表。两个列表里的事件都可以直接交给其他下游，只有需要 MySQL 语句时才调用 `toSql()`。设计见[第 7 节](design.md#sql-design)，验收见 [S51 至 S60](#sql-cases)。

| 调用 | 返回 | 约定 |
|---|---|---|
| `Transaction::getEvents()` | `EventCollection` | 保持日志原序及原始镜像 |
| `Transaction::toBackEvents()` | `EventCollection` | 按原序的逆序返回新建的逆向事件，全部转换成功后一次返回 |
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
- UPDATE 和 DELETE 使用下面的定位规则。正反向统一从当前事件的 before 取值。
- `toSql()` 仅检查当前事件。缺少定位键、所需字段或无法保真编码时抛 `SqlGenerationException`。逆向事件列表创建成功，不保证每条事件都能生成 SQL。应用可在第一条写入前完成整笔转换，如上例所示。
- 原始 DML 的 `getSql()` 可能为空，也可能是多行共享的来源语句。生成时只读历史结构和当前镜像。DDL 的 `toSql()` 返回原文，`type=DDL`、`parameters=[]`。原文可能依赖源会话、影响外库或隐式提交，仅供审阅。含 DDL 和行事件的事务须单独处理，避免重复写入。

<a id="locator"></a>

#### 默认主键和显式定位列

方法签名为 `Event::toSql(?array $locator = null): Sql`。`locator` 只作用于本次 UPDATE 或 DELETE 的 WHERE。INSERT、DDL 沿用原有生成规则。`Transaction::toBackEvents()` 仅负责逆序和镜像转换，调用者按需对逆向事件再次指定定位列。

```php
$event->toSql();                                      // 按事件当时的主键顺序定位
$event->toSql(locator: ['order_no']);                 // 按业务单号定位
$event->toSql(locator: ['tenant_id', 'order_no']);    // 按指定顺序组合条件
```

- 省略或传入 `null` 时，要求完整的真实主键，全部成员为可写、非空、无前缀的普通列。无主键或主键不完整时抛 `SqlGenerationException`，原因为 `NO_LOCATOR`。即使有非空唯一键也不自动选用。
- 显式传入非空有序列名列表时，整组替代主键。只接收历史列名，不接收值或 SQL 表达式。列须可写，能按历史类型和排序规则可靠比较。调用方保证在目标表及对应历史阶段，这组列按实际比较语义唯一。组件不查目标库，不推断唯一性，不在 Config 或共享表结构中记住选择。
- 两条路径都要求 before 中每一项存在且非 NULL。空列表、列不存在、生成列、缺值或 NULL 报 `NO_LOCATOR`，无法保真编码沿用 `UNSUPPORTED_VALUE`。JSON 和空间列不能用于等值定位。不回退到其他键，不跨镜像补值，不拼全行条件或 `LIMIT 1`。对照 [S53](#sql-cases) 和 [S343 至 S350](#schema-contract-cases)。

#### 恢复边界

跨事务恢复由调用方保存事务边界，按 binlog 最终结束段从新到旧遍历，每笔只调用一次 `toBackEvents()` 即可。以两阶段 XA 为例，先 PREPARE 的 A 在普通事务 B 提交之后才 COMMIT，交付顺序为 B、A，恢复顺序为 A、B。不能按准备时间或 GTID 数字排序。遇到 DDL 时单独处理结构边界。

正向执行要求目标行处于变化前状态，反向要求处于变化后状态，两者都要求事件发生时的表结构。定位条件无法检测同键数据是否已被覆盖。应用负责隔离目标、检查结果、控制事务及重试。触发器、外键级联、自增计数器等副作用不在行值还原承诺内。

事件列表不包含事务控制语句。回滚状态不触发自动求逆。调用方结合 `getStatus()` 和历史引擎决定处理哪些操作。两个转换方法都不访问数据库或改变订阅状态。异常离开回调时沿用原有的未确认重试规则。

<a id="diagnosis"></a>

## 2. 从症状定位

```mermaid
flowchart LR
    A{"首次异常"} -->|启动或恢复| B{"核对起点"}
    B --> C["锁冲突 · S09"]
    B --> D["采集或重置 · S01、S11、S14、S16"]
    B --> E["文件、位置或心跳 · S02、S07、S14、S28、S30、S40、S41"]
    A -->|字段和值| F{"核对行"}
    F --> G["列序或类型 · S03、S04、S19、S20、S29、S31、S37、S42、S44、S45、S46、S47 至 S50"]
    F --> H["缺列或 NULL · S05、S13、S31"]
    A -->|启动和结构修复| U["缺失 XA、刷新、外键和引擎 · S61 至 S68"]
    A -->|DDL 操作| V["操作列表与对象归属 · S69 至 S72"]
    A -->|表匹配、指定文件、压缩、局部 JSON、在线改表| EXT["S236 至 S247"]
    A -->|指定 GTID| W["定位、跳转与重置 · S73 至 S79"]
    A -->|逆向事件与 SQL| S["定位、参数、逆序与执行结果 · S51 至 S60"]
    A -->|回滚交付| R["状态、过滤和重试 · S21 至 S25、S34、S36"]
    A -->|QUERY| Q["对象归属与语句分类 · S26、S27、S32、S33、S35、S38"]
    A -->|交付或确认| I{"核对事务"}
    I --> J["XA · S07、S08、S13、S15 至 S18、S44"]
    I --> K["普通事务 · S06、S10、S12、S19、S43"]
```

| 观察到的错误 | 先核对什么 | 定位入口 |
|---|---|---|
| `SubscriptionLockedException` | 同一路径是否已有活跃订阅或未释放的生成器。不要删除锁文件 | [SubscriptionLock](src/Storage/SubscriptionLock.php) |
| `BootstrapException` | 账号权限、全局变量、采集窗口、结构适用性和外键检查 | [SnapshotBuilder](src/Runtime/SnapshotBuilder.php)、[SchemaVerifier](src/Runtime/SchemaVerifier.php) |
| `NOT_FOUND`、`SERVER_CHANGED`、`DATABASE_CHANGED`、`CASE_MODE_CHANGED` | 文件路径、源 UUID、库名及 lower_case_table_names | [启动模式](src/Runtime/Bootstrap.php)、[源端核对](src/Runtime/SourceInspector.php) |
| `BINLOG_PURGED`、`INVALID_POSITION`、`HISTORY_MISMATCH` | 日志清单、文件长度、上次确认位置、首个物理事件边界和轮转证据。写入时位置冲突也可能报 INVALID_POSITION | [BinlogHistory](src/Binlog/BinlogHistory.php) |
| `INVALID_SCHEMA`、`STORAGE_ERROR` | 断点版本、表数量、SQLite 可读写性、磁盘余量和 WAL | [CheckpointStore](src/Storage/CheckpointStore.php) |
| `BinlogException` | 首个失败事件的文件、位置、类型、列序和位图，先检查此前的 DDL | [SchemaDecoder](src/Binlog/SchemaDecoder.php)、[Layout](src/Binlog/Field/Layout.php) |
| `XA_NOT_FOUND`、`INVALID_XA`、`XA_ALREADY_EXISTS` | 完整分支标识、是否重复准备、准备段是否早于起点、准备段记录是否缺失或损坏 | [XaStore](src/Storage/XaStore.php) |
| GTID 切换被拒绝 | 核对候选地址、实际 UUID、D、E、P 和两项差集。区分源端落后与必要日志已清理，核对检查连接与复制连接是否指向同一实例 | [切换准入](design.md#gtid-handoff) |
| 重连次数或重放范围异常 | 对照启动阶段、是否收到有效事件或心跳、重连前的 SQLite 位点和待决 XA。回调抛出的网络异常不触发源端重连 | [SubscriptionRetry](src/Runtime/SubscriptionRetry.php) |
| 回调已返回，`getCheckpoint()` 落后 | 核对普通事务批次、首笔等待时间和心跳。若进程异常退出，按持久化位置判断可能重放的事务 | [CheckpointTracker](src/Runtime/CheckpointTracker.php) |
| 回调抛出异常 | 确认下游是否已经生效，再核对 SQLite 上次确认位置及待决分支 | [SubscriptionSession](src/Runtime/SubscriptionSession.php) |

报告问题时附上场景编号、代码版本和工作区差异、MySQL 配置、最小 SQL 顺序、故障注入时刻、最后确认与首个异常位置、预期和实际回调、待决数量及复现命令。字段问题附脱敏后的前后列序，XA 问题附准备段和结束段标识。不要附凭证或原始业务载荷。

<a id="scenarios"></a>

## 3. 验收场景

一项 1 分，所有断言均满足才计分。失败计 0 分，未运行、跳过和仅静态审查分别标记。每轮记录通过数、计划数和未执行清单。漏交付、最终结果确定前提前回调、提交与回滚状态错标、字段错配、确认越界或丢失待决 XA 任一项均阻断发布，其他项目得分不能抵消。

<a id="verification"></a>

### 验证进度

下表的既有证据按验证时的实现记录。涉及直接续读或移除摘要的改动以[本轮记录](#direct-results)为准。早期文档基线为 `caa435c`。S01 至 S50 的记录只描述当时已测的分支。**待实现**表示尚有代码差距，**已实现，待验证**表示行为已有实现但缺少对应验证，**离线验证通过**和**实机验证通过**仅覆盖列出的输入。**验证失败**需附失败输入、版本和实际输出。对于尚未确认源端是否产生的日志，先标注“待采样”，不预设事件序列。

| 场景 | 现有证据 | 下一次验证 |
|---|---|---|
| S01、S03 至 S07、S09 至 S12 | 本轮复跑单元、集成、Docker 恢复及万行回放，详见[记录](#baseline) | 扩展批量采集和多文件历史样本 |
| S08、S13、S15、S16 | 两版本的 XA 集成测试通过。S08 共 37 次回调，应用 29 笔提交，另有 8 笔回滚 | 扩展待决分支数量和故障时序 |
| S14、S17、S19、S20 | 已有用例，首轮未单独计分 | 按编号核对各分支，S20 区分结构演进与预期拒绝 |
| S18、S21 至 S25 | 已有离线用例通过，包含日志样本与构造流 | 源端实际回滚分组另见 S36 |
| S26、S27、S30 | 原有离线分支及分区名大小写用例通过 | 核对真实 QUERY、源端分区名拼写及心跳到达时序 |
| S31、S32 | 整数边界、六条 DDL 重试与库级归属已离线验证 | 实机核对时区、缺列和分区数据 |
| S29 | 两版本、两种元数据模式的 [HistoryTest](tests/Integration/HistoryTest.php) 通过，别名和错误重试另有离线用例 | 增加其他源编码时核对真实成员字节 |
| S33 | 显式库名、DEFAULT 和名为 encryption 的外库均已采样 | 新版本复核省略 DEFAULT 时的源端行为 |
| S34、S35 | DDL 回滚重试、未知 QUERY、保存点、外库过滤及错误码已离线验证 | 按源端样本扩充明确可忽略的对象类型 |
| S35 运维语句 | 单数 FLUSH TABLE 的空列表、单表和多表写法已实测，其他分类有离线覆盖 | 继续核对其他运维语句的真实 QUERY |
| S36 | 已验证 GTID OFF 和强制 GTID 一致性下的混合写入、XA 回滚和独立 COMMIT | 同一版本切换 GTID 设置作对照 |
| S37 | 已采集字典与 FULL 成员，两版实机验证 XA 恢复 | 区分源端拒绝的 SET 定义与可回放的协议样本 |
| S38 | 两版本普通事务与 XA 均通过，注释未保留 | 新版本改变日志写法时补样本 |
| S39 | 离线验证本地回滚、清空和确认。实机验证 `reset()` 采集失败和主动放弃旧待决记录 | 扩大采集窗口并发写入量 |
| S40、S41 | 离线验证通过，覆盖原始事件流、具名行解码、事务订阅及轮转 | 实机复验三个公开入口从断点直接读取、轮转后重连 |
| S42 至 S44 | 离线验证通过，覆盖连续改名、10 万行事务、混合事务重试、XA 重启及切换镜像策略 | 实机对照源端列序、建表写入的日志边界和 XA 准备段 |
| S45 | 两版本实机验证 latin1、utf8mb4 和 binary，覆盖 ALTER、断点恢复与重新采集 | 增加编码时须证明能唯一还原成员字节 |
| S46 | 两版本、两种元数据模式通过，含位字面量、DDL 回放、重启和重新采集 | 其他字符集的位字面量仍需逐一核对源端字节 |
| S47、S50 | 低精度配置下离线及四组实机验证通过，含改列、重启、XA 提交及回滚 | 其他 PHP 小版本继续核对浮点格式 |
| S48、S49 | 字段边界、上游场景和两份真实事件集合通过，详见[记录](docs/verification-history.md#field-results) | 增加真实字段样本时保留输入、源端字节及 PHP 预期值 |
| [S51 至 S60](#sql-cases) | 逆向、定位和编码有离线测试，文本键已在双版本回放 | 显式定位见 [v11 验证](#primary-results)，补齐独立恢复库和全字段对照 |
| [S61 至 S68](#phase1-cases) | 启动、缺失决策、结构刷新已实测，外键检测有离线测试 | 核对更多采集窗口及强杀场景 |
| [S69 至 S72](#phase2-cases) | 离线覆盖操作分类与交付 | 补齐真实混合 DDL、重试及快照对照 |
| [S73 至 S79](#phase3-cases) | 已实测跨文件定位、跳转与重置 | 补齐定位性能和故障矩阵 |
| [S81 至 S90](#review-xa) | 部分离线和实机验证通过，详见[本轮记录](#architecture-results) | 区分模拟中断与真实强杀 |
| [S91 至 S100](#scan-cases) | 离线和双版本样本通过，见[验证记录](#scan-results) | 目标组边界复核、定位期间崩溃轮转、跳转发布期间强杀仍待单独验证 |
| [S101 至 S110](#recovery-cost) | 离线和双版本样本通过，见[文件头与采集验证](#header-results) | 批量采集见 [v11 验证](#primary-results)，补测百文件流量、窗口写入和轮转 |
| [S111 至 S120](#checkpoint-cases) | 离线回归、双版本强杀恢复和本地规模测试通过，见[断点验证](#checkpoint-results) | 高延迟磁盘、真实下游与跳转发布时强杀仍需专项实测 |
| [S121 至 S130](#disconnect-cases) | 单元测试与双版本 Docker 恢复通过，见[断线验证](#disconnect-results) | 跨机房网络故障和 TLS 连接中断仍需专项复测 |
| [S131 至 S144](#runtime-cases) | 离线验证与双版本实测范围见[运行边界验证](#runtime-results) | 错误码组合与极端内存压力仍需单独实测 |
| [S145 至 S158](#buffer-cases) | [缓存与分块验证](#buffer-results)覆盖单元、双版本实机和本地回放 | 实际满盘、宽表峰值和高并发临时盘压力仍需专项验证 |
| [S359 至 S369](#evolution-cases) | [双版本、重启与组复制验证](#evolution-results) | [设计与写入条件](design.md#evolution)。8.4 本轮重加入未产生视图事件 |
| [S351 至 S358](#final-boundaries) | [空间回放、轻量读取与物理边界](#position-results) | MySQL 双版本和离线边界验证通过，未生成超过 4 GiB 的真实文件 |
| [S343 至 S350](#schema-contract-cases) | [v11 单元和双版本验证](#primary-results) | 新增定位类型时核对正反向值和未触及行 |
| [S330 至 S342](#key-parts) | [旧版定位、索引成员和 GIPK 验证](#key-part-results) | SET 显式定位、主键成员和 GIPK 见 [v11 验证](#primary-results) |
| [S310 至 S329](#index-probe-cases) | [旧探测](#index-probe-results)、[压缩表](#compressed-probe-results)、[刷新与分权](#index-lifecycle-results) | 探测场景已取消，分权续读见 [v11 验证](#primary-results) |
| [S302 至 S309](#member-cases) | [成员、结构与 SQL 验证](#member-results) | S307、S309 见 [v11 验证](#primary-results) |
| [S292 至 S301](#contract-cases) | [名称、异常与确认验证](#contract-results) | [消费契约](design.md#contract-design) |
| [S280 至 S291](#boundary-cases) | [排序规则、事务边界和展开限制验证](#boundary-results) | [统一事务边界](design.md#boundary-design) |
| [S270 至 S279](#ddl-default-cases) | [语句默认值与消费入口验证](#ddl-default-results) | [结构构建与校验分层](design.md#ddl-defaults) |
| [S260 至 S269](#handoff-payload) | [换源与压缩事务验证](#handoff-results) | [换源和载荷边界设计](design.md#handoff-payload) |
| [S248 至 S259](#lifecycle-cases) | [单元与本地样本](#lifecycle-results)覆盖物理边界、资源释放、语句共享与交付 | [生命周期设计](design.md#lifecycle) |
| [S236 至 S247](#extended-cases) | [单元与双版本实测](#extended-results) | [过滤、定位、事务压缩、JSON 与兼容性](design.md#extended-design) |
| [S227 至 S235](#metrics-cases) | [单元测试与报文回放](#metrics-results) | [事务元数据、延迟和订阅计数](design.md#metrics-design) |
| [S219 至 S226](#access-cases) | [单元、双版本集成和读取耗时](#access-results) | [访问成本、消费模式与模块分工](design.md#access-design) |
| [S210 至 S218](#seek-cost-cases) | [跳转、传输和运行状态验证](#seek-cost-results) | 保持 v9 格式和公开 API，沿用原有确认、异常和授权语义 |
| [S198 至 S209](#refactor-cases) | [四批重构验证](#refactor-results) | 沿用 v9、公开 API 和原确认时机 |
| [S192 至 S197](#subscription-callback-cases) | [链式回调和授权隔离通过](#v9-results) | 回调变更只影响下一次显式订阅 |
| [S186 至 S191](#special-event-cases)、[V06](#special-event-workload) | [双版本三节点实测](#v9-results)及异常组回放 | 未采到的事务上下文继续拒绝 |
| [S163 至 S185](#failover-cases)、V10 | [集合、恢复、两节点换源验证](#v9-results) | 三候选故障组合、强杀矩阵及大文件成本待专项验证 |
| [S162](#vacuum-cases) | [手动整理、空闲页与待决分支恢复通过](#v9-results) | 实际满盘需单独验证 |
| S02、[S28](#direct-cases)、[S159 至 S161](#resume-cases)、V01 | 已实现，见[离线验证](#direct-results) | 复验真实采集并发、维护后重建、源端轮转与大文件网络流量 |

### 已建立的恢复与字段用例

| 编号 | 输入量和执行分支 | 预期数据或行为 | PHPUnit 用例 → 排查模块 |
|---|---|---|---|
| S01 | 固定 P0，比较 INSERT、UPDATE 和再加 1 条 ALTER 的两段日志 | 前两笔允许保留 P0，依次读到金额 37、38。含 ALTER 的窗口拒绝发布 | [HistoryTest](tests/Integration/HistoryTest.php) → Bootstrap、BinlogHistory |
| S02 | 运维重置日志并重排两个 INT，复用源 UUID、文件名和合法偏移 | 不保证能探测替换。维护方先对齐下游和起点，按 S160 验收。普通停机改表见 S04 | [维护边界](#direct-resume) |
| S03 | 2 行、2 次 ALTER，逐事务恢复。latin1 配置，中文列、État 和 Étape 忽略大小写改名，重排同类型列 | 第一行 金额=37、État=8，第二行 status=80、金额=370。索引子句不影响 status 的映射。ENUM 和 SET 各自返回原成员 | [HistoryTest](tests/Integration/HistoryTest.php) → IdentifierCase、TableEditor、Layout |
| S04 | 停机期间插入 2 行，改序、增删列、改名、轮转、同名重建，混入外库同名表 | 各版本列名和 NULL 按当时结构返回，重建后只见 latest=42，外库不混入 | [SchemaDecoderTest](tests/Integration/SchemaDecoderTest.php) → SchemaDecoder、SchemaRepository |
| S05 | 1 次会话级 MINIMAL UPDATE，先严格后放行 | 默认拒绝且断点不变。放行后 before={id:1}、after={金额:22}、变化列仅金额 | [HistoryTest](tests/Integration/HistoryTest.php) → SubscriptionSession、Event |
| S06 | DDL 回调抛异常、SQLite 中止、回调期间强杀进程 | 旧结构和位点保留，重启只重放未确认事务 | [SubscribeTest](tests/Integration/SubscribeTest.php) → SubscriptionSession、CheckpointStore |
| S07 | 1 笔待决 XA、1 笔普通事务，源库正常重启，清除旧文件后提交 XA，再强杀重启 | 先收到 id=5，再收到 {id:4,b:40,a:50}。空闲轮转无回调，重启后下一行 id=6 | [RecoveryTest](tests/Docker/RecoveryTest.php) → BinlogHistory、XaStore |
| S08 | 32 个 XA 分支，24 提交、8 回滚，穿插 4 笔普通事务及 1 笔结束标记，每 4 次回调恢复一次 | 共 37 次回调，29 笔 COMMITTED、8 笔 ROLLED_BACK，顺序与结束段一致。仅应用 29 笔提交后主键集合与源表一致，待决数为 0 | [XaTest](tests/Integration/XaTest.php) → XaStore、事务组装 |
| S09 | 1 个 SQLite 路径下并发启动，强杀持锁进程后再启动 | 拒绝第二消费者，允许只读查询，进程退出后可接管 | [StartupTest](tests/Integration/StartupTest.php) → SubscriptionLock |
| S10 | 1,001 个空事务，另测心跳和半笔事务中断 | 批次写入 1,000 和 1,001 的边界。中断只确认此前完整事务 | [SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php) → SubscriptionSession |
| S11 | 1 个 ON DELETE CASCADE 子表，开启检查后 `reset()` | 拒绝采集并保留旧断点 | [HistoryTest](tests/Integration/HistoryTest.php) → SnapshotBuilder |
| S12 | 预写 100 笔 × 100 行，每行 128 字节载荷。第 50 笔后改序并轮转，回放到第 5,000 行停订再恢复 | 100 笔 DML、1 笔 DDL。id 连续 1 至 10,000，a=id，b=-id，列序从 id,a,b,v 变为 id,b,a,v。两次重载断点均一致 | [ReplayTest](tests/Workload/ReplayTest.php) → 复制流、结构、SQLite |
| S13 | 1 笔 MINIMAL XA UPDATE 写入 NULL，穿插 1 笔 INSERT。准备和恢复结束段时分别切换严格模式，提交与回滚各一轮 | 严格模式两次拒绝，待决数分别保持 0 和 1。放行后先收到 id=2，再收到 before={id:1}、after={v:null}，待决清零 | [XaTest](tests/Integration/XaTest.php) 的 testPartialXaImagesAreCheckedAtPrepareAndAfterRestart → SubscriptionSession、XaStore |

### 补充场景与现有用例的对应关系

以下场景以现有 PHPUnit 代码为基础整理。它们没有单独计入首轮分数，下一轮按编号记录结果。

| 编号 | 输入量和执行分支 | 预期数据或行为 | PHPUnit 定位 |
|---|---|---|---|
| S14 | 分别替换 UUID、库名、大小写模式、文件名、非法位置或损坏结构。再模拟 `reset()` 写入失败 | 对应原因可区分。校验失败不覆盖旧断点，重置写入失败保留完整快照 | [StartupTest](tests/Integration/StartupTest.php)、[CheckpointStoreTest](tests/Unit/CheckpointStoreTest.php) |
| S15 | 1 个 XA 分支，分别在 PREPARE 写入、结束段回调、结束段确认阶段注入异常，分别覆盖提交和回滚 | 准备失败无待决记录且位点不动。后两种失败均保留准备段，再次交付同一事务，成功后清零 | [XaTest](tests/Integration/XaTest.php) · `testPrepareAndCommitAreAtomicWithCheckpoint` |
| S16（由 S61 至 S63 细化） | 首次采集时已有待决 XA，随后读到独立结束段 | 首次采集和重置成功，未提供授权时报 XA_NOT_FOUND，已有本地准备记录时正常恢复 | [XaTest](tests/Integration/XaTest.php) · `testFreshStartAndResetAllowPendingXaAndAskAtDecision` |
| S17 | XA 分支 A 持有 id=1，普通事务 B 写 id=2。在回调中分别制造锁等待和死锁 | 1205 或 1213 向上传播。保留 A 的准备段，重试依次收到 id=2、id=1，待决数归零 | [XaTest](tests/Integration/XaTest.php) · `testSourceLockWaitInCallbackLeavesPreviousPrepareRecoverable`、`testCallbackDeadlockVictimCanRetryWhileXaIsPending` |
| S18 | 重放 3 份各 40 个事件的 XA 日志，另注入准备段摘要错误、无效载荷和分支不匹配 | 匿名及带标签 GTID 正确恢复，单阶段提交直接交付。含订阅行的 XA 回滚应恢复原行并交付 ROLLED_BACK。损坏和不匹配的输入必须拒绝 | [离线 XaTest](tests/Unit/XaTest.php)、[用例来源](tests/fixtures/README.md) |
| S19 | 1 笔跨 2 表事务包含 3 次插入、1 次更新、1 次删除。另以 2 行数据做 CREATE TABLE AS SELECT | 第一笔仅 1 次回调，事件依次为插入、插入、插入、更新、删除。建表事务先 DDL 再 2 行，一起确认 | [SubscribeTest](tests/Integration/SubscribeTest.php) · `testCommitGroupsStatementsAndOnlyWritesPositionForDml`、`testCreateSelectIncludesRowsBeforeAck` |
| S20 | 回放本地、Canal 和 Maxwell 的 DDL 数据集，按数据集顺序执行，逐步重载快照 | 列序、类型、主键成员及引擎符合预期。合法但不支持的操作应停止。手写非法 SQL 的诊断细节不计入兼容性验收 | [DdlRegressionTest](tests/Unit/Schema/DdlRegressionTest.php)、[SchemaMysqlTest](tests/Integration/SchemaMysqlTest.php)、[样本数量及差异](tests/fixtures/README.md) |

<a id="rollback-cases"></a>

### 回滚交付专项 · S21 至 S24

以下场景不计入首轮结果。普通回滚使用明确给定的日志事件序列，不假定每次源端执行 ROLLBACK 都会生成这些行。

| 编号 | 输入量和执行分支 | 预期数据或行为 | PHPUnit 定位 |
|---|---|---|---|
| S21 | 离线组装 BEGIN、2 行订阅库 DML、ROLLBACK。两行分别带 InnoDB 和 MyISAM 历史结构 | 1 次 ROLLED_BACK 回调，2 行原序保留，前后镜像不互换。两种状态判断互斥。应用按引擎筛选后只处理选中的行 | [RollbackTest](tests/Unit/RollbackTest.php) |
| S22 | 1 笔带行回滚后接 1 笔提交。回滚回调直接返回，再以返回 `false` 重复同一场景 | 每轮回调 2 次，业务仅应用 1 笔。第二次回调内可见回滚结束位点，确认后重启不重发 | [RollbackTest](tests/Unit/RollbackTest.php) |
| S23 | XA A 准备 2 行，普通 B 提交，重启后 A 回滚。分别注入回调异常和 SQLite 确认失败 | 回调拿到 A 的原序行、历史结构、准备段和回滚段标识。失败时仍停在 B 后，A 待决。再恢复只重试 A 的 ROLLED_BACK，成功后清除 A 并推进位点 | [RollbackTest](tests/Unit/RollbackTest.php) |
| S24 | 未提供缺失处理回调，分别输入空普通回滚、仅外库行的 XA 回滚，以及准备段缺失或损坏的独立 XA 回滚 | 前两种零回调，可正常确认。后两种零回调，分别报 XA_NOT_FOUND、INVALID_XA，保留上次已确认位点 | [RollbackTest](tests/Unit/RollbackTest.php) |

<a id="review-cases"></a>

### 新增验收 · S25 至 S50

这些编号未计入首轮实测。S25 见 [RollbackTest](tests/Unit/RollbackTest.php)，S26、S27、S32、S33 见 [DdlDeliveryTest](tests/Unit/DdlDeliveryTest.php)，S28 见 [CheckpointStoreTest](tests/Unit/CheckpointStoreTest.php) 和 [HistoryTest](tests/Integration/HistoryTest.php)，S29 见 [RowDecoderTest](tests/Unit/RowDecoderTest.php)，S30 见 [SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php)，S31 见 [RowDecoderTest](tests/Unit/RowDecoderTest.php) 和 [SubscribeTest](tests/Integration/SubscribeTest.php)，S34、S35 见 [QueryRoutingTest](tests/Unit/QueryRoutingTest.php)，S37 见 [BinaryMemberTest](tests/Unit/BinaryMemberTest.php)。S33、S35、S36、S38 的源端回归见 [SourceQueryTest](tests/Integration/SourceQueryTest.php)。S37、S45、S46 的字典、转换和重启见 [HistoryTest](tests/Integration/HistoryTest.php)。S39 见 [CheckpointStoreTest](tests/Unit/CheckpointStoreTest.php)、[SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php)、[StartupTest](tests/Integration/StartupTest.php) 和 [XaTest](tests/Integration/XaTest.php)。S40、S41 见 [ContinuityTest](tests/Unit/ContinuityTest.php)，S42 至 S44 见 [DdlDeliveryTest](tests/Unit/DdlDeliveryTest.php)、[SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php) 和 [BinaryMemberTest](tests/Unit/BinaryMemberTest.php)。示例里的事件名省略了与判断无关的头部和控制事件。

#### S25　同一条 XA ROLLBACK 的三种上下文

设当前断点 P0，A 和 B 是两个不同的完整 XA 标识。用下面三条独立日志序列判断该从何处恢复行。第一条为离线构造的边界用例，不假设所有回滚都会产生这样的日志。

| 日志序列 | 预期回调 | 位点和待决记录 |
|---|---|---|
| START A → INSERT id=7 → END A → ROLLBACK A | 一次 ROLLED_BACK，`getAfter() === ['id'=>7]`，`getPrepareGtid() === null` | 成功后确认回滚段。不读、不删准备段。回调失败时仍在 P0，重读整个分支 |
| START A → INSERT id=7 → END A → PREPARE A → 普通事务 id=8 → ROLLBACK A | 先交付 id=8 的 COMMITTED，再交付 id=7 的 ROLLED_BACK。准备时无回调 | 准备后待决数为 1。回滚回调抛异常时保留该记录和 id=8 的确认位置，重试成功后待决数为 0 |
| 只有独立 ROLLBACK A，找不到准备段且未提供缺失处理回调 | 零回调，`XA_NOT_FOUND` | 停在 P0。即使后面有普通事务也不越过该错误 |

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
| `CREATE SPATIAL INDEX sx ON shop.geo(pt)` | 1 条 DDL。保留原文和目标表。确认后重启，字段与主键不变 |

另用 `CREATE UNIQUE INDEX uq ON shop.t(a)` 和 `CREATE FULLTEXT INDEX ft ON shop.docs(body)` 验证两个正例。预先准备无重复值的 a 和 TEXT 类型的 body。分别核对 DDL 原文、目标表、确认位点及未改变的字段和主键。

<a id="direct-cases"></a>

#### S28　按持久化位点请求复制流

准备有效断点 `binlog.000123:943718400`，表结构 V1。记录客户端发出的每条 `COM_BINLOG_DUMP` 的文件名和四字节起始位置，以及接收的物理事件范围。仅核对业务回调次数无法排除先下载再丢弃历史的实现。

| 输入 | 预期 |
|---|---|
| `getCheckpoint()`，再单独 `initialize(RESUME)` | 前者只读本地，后者核对源和位置范围。复制命令共 0 条，无断点写入 |
| 三个流式入口分别用已有断点 AUTO、RESUME 启动 | 每轮第一条且唯一的复制请求为 `binlog.000123:943718400`，无更早区间读取。只有订阅可确认后续事务 |
| 文件大小恰为 943718400，收到起始控制包、心跳，再追加 id=900001 | 空闲期间位点不变。追加后只交付该标记事务。新断点格式无 `history_digest` |
| 首个普通物理事件长度 100，结束位置 943718501 | 预期结束位置为 943718500。报 `HISTORY_MISMATCH`，错误事件不交付，C 不变 |
| 同一事件位置正确但 CRC32 损坏 | 校验失败，零业务回调，不进入断线重试，不推进 C |
| 分别移除文件、将文件长度缩短至 943718399、替换源 UUID | 前两者分别报 `BINLOG_PURGED`、`INVALID_POSITION`，第三项按 S14 拒绝。均不自动重建或跳到最新位置 |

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

#### S30　有限扫描和空闲心跳

离线给同一段合法的物理事件流插入 HEARTBEAT 和 HEARTBEAT_V2。对照组不插心跳。以下位置只用于说明字节边界。

| 输入 | 期望 |
|---|---|
| 已验证到 300，目标 500。插入报告位置 800 的心跳，再输入长度 200、结束位置 500 的物理事件 | 心跳后仍在 300，不提前完成校验。最终边界为 500，与无心跳对照组一致，业务回调数相同 |
| 相同输入，但物理事件结束位置改为 501，长度仍为 200 | `HISTORY_MISMATCH`，零业务回调，断点不变 |
| 已追平、无待刷新事务，连续收到 3 个心跳 | 零业务回调、零 SQLite 位点更新。请求 stop 后在下一次事件检查时退出 |
| 已有 1 笔待刷新空事务结束于 300，满 1 秒后收到位置 800 的心跳 | 只确认 300，不写入 800 |

若目标仍为 500，物理进度停在 300 且持续收到心跳，在首次检测到无进展时间达到读取超时的心跳上抛 `RuntimeException`。异常包含目标 500 与实际位置 300，原断点不动。计时仅用于有固定终点的扫描。实时空闲订阅不受此限制。该离线用例不推断 MySQL 一定会在历史事件中间发送心跳。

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

离线构造异常边界。P0 的 shop 中没有 `tmp` 表。依次输入 `BEGIN → CREATE TABLE shop.tmp (id INT) → ROLLBACK`，并在后面追加一个标记事务。期望在 ROLLBACK 抛 `BinlogException`，零回调，标记事务未交付。重载 SQLite 后位点仍为 P0 的值，表清单无 `tmp`。从 P0 重放同一输入仍在同一处停止。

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
| 从故障后的 384 重放完整后续日志 | 依次交付 INSERT 和 DROP，最终位点与完整组一致 |

#### S41　三种入口的连续性

对 S40 的缺行输入分别读取原始事件、具名行和事务。三者都应报 `HISTORY_MISMATCH`。原始入口最后一个有效物理事件为 TABLE_MAP，具名行入口无行，事务入口只交付已完成的建表。前两个入口不推进消费断点。另验证完整轮转、真实 ROTATE 前断档、无依据的模拟轮转及目标文件头异常。完成轮转时只有订阅可确认新文件头结束位置，含紧随格式描述的 PREVIOUS_GTIDS。详见 [S109、S110](#recovery-cost)。

#### S42　多对改名和后续 ALTER

建立 `a(id, left_v)` 和 `b(id, right_v)`，执行 `RENAME TABLE a TO tmp, b TO a, tmp TO b`。预期只有一条 DDL，表名为空，变更列表按原顺序包含三对改名。每一对的前后定义相同。确认并重开 SQLite 后仅有 `a(id, right_v)` 和 `b(id, left_v)`。再执行 `ALTER TABLE b ADD score INT, RENAME TO c`，预期原表 b，目标 c，后续 c 的有序列为 `id, left_v, score`。任一步失败都不能发布中间名称。

#### S43　纯行事务与混合事务

一笔事务插入 10 万行，主键依次为 1 至 100000。预期一次回调，`isDdl()` 为 false，结构无写入。另用一笔建表并插入两行的事务，预期 `isDdl()` 为 true，有序事件为 DDL、INSERT、INSERT，后两行 id 为 7、8。回调失败时表与位点均不发布，重试成功只写一次该表结构。

#### S44　普通断点和 XA 的历史结构

沿用 [S37](#binary-members) 的二进制成员和行值，使用 `PRIMARY KEY(s,e)`、InnoDB 和 `utf8mb4_bin`。对照 DDL 确认后重开的 SQLite 列定义与 XA 结束段回调中的历史列定义，逐项比较列序、成员、排序规则、主键和引擎。准备段持久化后重启，预期成员原始字节、行值及主键顺序均保持一致，待决记录只在确认结束段后删除。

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
- XA 载荷使用当前格式。读取时发现版本不匹配，报 `INVALID_XA` 并保留断点。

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

### 逆向事件与 SQL 验收 · S51 至 S60

以下为验收标准，实际覆盖范围见[本轮验证](#architecture-results)。除特别说明，列按示例顺序定义。离线测试先独立断言事件序列、类型和镜像，再对每个事件调用 `toSql()`，核对模板、参数、纯文本及失败阶段。实机对照见 S60。

#### S51　插入与删除互逆

`shop.items(id INT PRIMARY KEY, note VARCHAR(8) NULL)` 插入 `(7, NULL)`。正向类型为 INSERT，参数是 `[7, null]`。反向类型为 DELETE，参数是 `[7]`。若同一行来自 DELETE，交换两项预期。

```sql
INSERT INTO `shop`.`items` (`id`, `note`) VALUES (?, ?)
DELETE FROM `shop`.`items` WHERE `id` = ?
```

另测一条多行 INSERT 同时插入 `(7,NULL)` 和 `(8,NULL)`。即使两行共享来源 SQL，也只生成两条单行语句，参数分别为 `[7,null]` 和 `[8,null]`。去掉主键后，`toBackEvents()` 仍返回两条 DELETE，before.id 依次为 8、7，after 均为 null。原 INSERT 仍能生成 SQL，逆向 DELETE 在调用 `toSql()` 时才报 `NO_LOCATOR`。

#### S52　更新联合主键

`shop.orders(tenant_id INT, id INT, amount DECIMAL(12,2), PRIMARY KEY(tenant_id,id))` 从 `(7,100,'100.00')` 变成 `(7,200,'150.00')`。逆向事件的 before 为 `(7,200,'150.00')`，after 为 `(7,100,'100.00')`。两次 `getChangedColumns()` 都返回 `['id','amount']`。两个事件的 SQL 模板相同。

```sql
UPDATE `shop`.`orders` SET `id` = ?, `amount` = CAST(? AS DECIMAL(12,2)) WHERE `tenant_id` = ? AND `id` = ?
```

正向参数为 `[200, '150.00', 7, 100]`，反向为 `[100, '100.00', 7, 200]`。反向纯文本必须定位新键，执行后 `(7,200)` 消失，`(7,100)` 的金额为 `100.00`，其他租户不变。

```sql
UPDATE `shop`.`orders` SET `id` = 100, `amount` = CAST('100.00' AS DECIMAL(12,2)) WHERE `tenant_id` = 7 AND `id` = 200
```

#### S53　显式定位与部分镜像

下表的 `toSql()` 作用于原事件，最后一列先调用所属事务的 `toBackEvents()`，成功后再测试逆向事件。

| 输入 | 原事件 SQL | 逆向结果 |
|---|---|---|
| 无主键，有 `UNIQUE(b,a)`，两列均为 NOT NULL，删除完整行 `a=1,b=2` | 默认报 `NO_LOCATOR`。显式 `locator: ['b','a']` 时按 b、a 排列，参数 `[2,1]` | INSERT 按列序绑定 `[1,2]` |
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
- `ENUM('春','秋')` 的秋写入序号 2，`SET('甲','乙','丙')` 的甲和丙写入掩码 5。缺少原始数值且不能唯一确定序号的空成员报 `UNSUPPORTED_VALUE`。空间列按 MySQL 内部字节整体回放，SRID 与 WKB 均保持原值，见 [S351 至 S352](#final-boundaries)。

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

<a id="phase1-cases"></a>

### 第一阶段验收 · S61 至 S68

三阶段涉及订阅恢复的用例共用以下判定方式。先用 PHPUnit 构造日志和故障，再按需用 Docker MySQL 8.0、8.4 采集实际日志。每次比较业务回调及缺失处理回调各自的次数、顺序和参数。持久化结果在关闭并重开 SQLite 后读取，同时核对下一读取位置、表结构和待决分支。下列预期与[实测记录](#architecture-results)分开列出。

#### S61　起点前的 XA 不阻止采集

在 P0 前 PREPARE A，保持 A 未结束。账号具备原有订阅权限但没有 `XA_RECOVER_ADMIN`。分别测试首次 AUTO、独立初始化和 `reset()`。采集窗口稳定时均成功，源端查询中 `XA RECOVER` 次数为 0。P0 后提交普通事务 B，再结束 A。B 先回调一次。未提供缺失处理回调时，在 A 处报 `XA_NOT_FOUND`，断点仍在 B 后。另测已有 A 准备记录的 RESUME，按原流程交付 A。本场景细化 S16 的启动约定。

#### S62　缺失处理的返回值与终态

P0 后遇到独立 XA 结束段，结束位置 P1，之后有一笔普通事务 C。分别对 COMMIT、ROLLBACK 执行以下矩阵。传入的 `getXaId()`、`getGtid()`、文件和结束位置与日志一致，状态分别为 COMMITTED、ROLLED_BACK，`getPrepareGtid()` 为 null，`getEvents()` 为空集合，`hasEvents()` 为 false。该结束段业务回调始终为 0 次。

| 缺失处理 | 预期 |
|---|---|
| 未提供 / 返回 false | 分别调用 0 / 1 次，报 `XA_NOT_FOUND`，停在 P0，不交付 C |
| 抛出异常 | 调用 1 次，原异常上抛，停在 P0 |
| 返回 true | 调用 1 次，立即确认 P1，C 正常交付。重启不再询问该段 |

另用一笔完整普通事务作对照。业务回调返回 false 时保持 S22 的正常确认语义，不调用缺失处理。

#### S63　只允许放弃明确缺失的分支

已保存空准备段、已保存有行准备段、本段直接回滚、单阶段提交均不进入 `onMissingXa`。篡改准备段载荷报 `INVALID_XA`，SQLite 读失败报存储错误，两者都不询问应用。沿用 S62 的 P0、P1 和 C。A 缺失、B 已准备时，允许跳过 A 不得改变 B。在返回 true 到位点提交之间，分别强杀进程、注入 SQLite 写失败，恢复后仍从 P0 读 A，允许再次询问。提交后强杀，恢复从 P1 读 C。`events()` 和 `rows()` 两入口均不执行此回调。

#### S64　只刷新结构，保留原位点

断点 P0 在 `binlog.000007:1200`，旧结构为 `items(id INT, price INT)`，另表有待决 A。暂停写入并追平后，在隔离环境将源表第二列改为 `amount`，该修改未写入订阅日志。之后写入 `(7,39)`。确认这条积压行适用新结构后调用 `syncSchema()`。返回的文件、位置和原事件时间均不变。重启后第一行严格等于 `['id'=>7,'amount'=>39]`，没有 price 键。A 的准备段字节不变，终态仍使用准备时的表结构。刷新本身无业务回调。

#### S65　刷新失败与适用边界

| 条件 | 预期 |
|---|---|
| 无断点 / 其他进程正在订阅 | 分别报 `NOT_FOUND` / `SubscriptionLockedException`，不创建订阅 |
| 源 UUID 不符、旧文件已清理、采集窗口出现 ALTER 或轮转、写入中断 | 分别拒绝发布，P0、旧结构和 A 均保留 |
| 采集窗口只有正常 INSERT | 允许刷新，位置仍为 P0，续读交付该行一次 |
| P0 后先有旧结构行，随后有改名 DDL | 使用普通 RESUME，断言旧行仍为 price，DDL 后为 amount。此场景不调用刷新，当前结构无法解释旧行 |

#### S66　级联约束在回调前拒绝

开启检查，对订阅库子表分别执行 CREATE 带约束和 ALTER ADD FOREIGN KEY。将 ON DELETE、ON UPDATE 分别与 CASCADE、SET NULL 组合。每组都在该 DDL 回调前停止，断点、列和主键保持旧值。已有约束的初始化、重置和结构刷新同样拒绝发布。关闭检查时按原有 DDL 规则演进，零条合成级联行。

#### S67　级联检查的作用范围

RESTRICT、NO ACTION 和省略动作的外键正常演进。外库子表引用订阅库父表时只按外库处理，订阅库子表引用外库父表且含级联动作时拒绝。多子句 ALTER 在添加列后新增受限约束，整条失败，重开后新增列不存在。字符串或注释中含 CASCADE 不触发检查。用实际生效的外键约束做正例，不能按原文查找关键字。

#### S68　引擎来源及回滚交付

在默认 InnoDB 的写入会话创建未指定 ENGINE 的新表 a，显式创建 MyISAM 表 b，再 `CREATE TABLE c LIKE b`。历史引擎依次为 `INNODB`、`MYISAM`、`MYISAM`。对 c 仅添加列，引擎不变。显式改为 InnoDB 后重启，c 为 `INNODB`。已有表首次采集以字典实际结果为准。复用 S21、S36 核对回滚事件取当时的引擎。会话将默认引擎改成其他值又省略 ENGINE 的无来源建表超出约定，不用最新表结构回填历史。

<a id="phase2-cases"></a>

### 第二阶段补充验收 · S69 至 S72

本阶段先验收 [S51 至 S60](#sql-cases) 的逆向事件与单条 SQL，再验证[操作对象](design.md#ddl-operations)。以下以操作类型和目标简写断言。每条 DDL 均保留原文、一次事件和原有结构变化，额外合成的 DML 为零。

#### S69　区分清表、清分区与删分区

沿用 [S32 的六组源数据](#ddl-examples)。`TRUNCATE TABLE orders` 得到 `TRUNCATE_TABLE` 和空分区列表。清空 p0 得到 `TRUNCATE_PARTITION`、`['p0']`，删除 p0 得到 `DROP_PARTITION`、`['p0']`。两者清除的数据相同但动作不同。分别验证 `DROP_TABLE` 的表名为 orders，`DROP_DATABASE` 的 database 为 shop、table 为 null，库内表数不改变操作数。第六组交换见 S70。

#### S70　交换分区是一个双表操作

`ALTER TABLE shop.orders EXCHANGE PARTITION p0 WITH TABLE shop.staging` 的 `getDdlOperations()` 长度为 1，类型 `EXCHANGE_PARTITION`，主表 `shop.orders`，`partitions=['p0']`，交换表 `shop.staging`。`getTable()` 为 null，`getSchemaChanges()` 有两项。沿用 S26 验证大小写、默认库和订阅范围。仅一端属于订阅库时停止，双方均为外库时不回调。

#### S71　多子句和多目标保留声明顺序

`ALTER TABLE items ADD COLUMN n INT, DROP COLUMN note` 返回 `[ADD_COLUMN(n), DROP_COLUMN(note)]`。`RENAME TABLE a TO b, c TO d` 返回两个 RENAME_TABLE 操作，旧、新表名按 a→b、c→d 配对。`DROP TABLE b,d` 按顺序返回两个 DROP_TABLE。对多分区样本分别断言指定的分区名列表与 `TRUNCATE PARTITION ALL` 的全分区标记，不能把 ALL 当作名为 ALL 的分区。

#### S72　操作列表与重试、逆向相互独立

第一次收到 S70 时抛异常，断点不变，重启后操作类型、双方库表、分区、原文和结构变化逐项相等。正常返回后只确认一次。普通 DML 与逆向 DML 的操作列表均为 `[]`。DDL 仍可取得原文，`toBackEvents()` 仍报 `IRREVERSIBLE_DDL`。混合事务只在对应 DDL 事件上提供操作，日志中真实存在的行照常交付。

<a id="phase3-cases"></a>

### 第三阶段验收 · S73 至 S79

G100、G101 等代指完整 GTID，目标按日志中的位置匹配。设已有断点 C 在 G100 之后，H 为开始定位时固定的源端日志末尾。下表中的组和文件边界从实际样本读取。

#### S73　跳到目标之前并保留结构演进

| 日志组 | 内容 | `seekToGtid(G105)` 成功后的结果 |
|---|---|---|
| G101 | INSERT id=1 | 不回调 |
| G102 | ADD COLUMN age | 新结构含 age |
| G103 | UPDATE age=18 | 不回调 |
| G104 | RENAME COLUMN age TO years | 快照含 years，不含 age |
| G105 | INSERT id=2、years=20 | 下一读取位置为 G105 起点，RESUME 首次交付 id=2、years=20 |

另以 G102 为目标，发布的结构仍无 age，续读首先交付 G102 的 DDL。若目标恰为下一组，位置不越过它。目标为外库组时不补造业务回调。

#### S74　跳转跨越 XA 和轮转

G101 准备 A，G102 准备 B，G103 结束 B，随后日志轮转，G104 是普通事务，G105 提交 A。跳到 G104 前应只保留 A 及其历史行，重启先收到 G104，再收到 A 的终态和准备 GTID G101。跳到 G101 前时 A 尚未暂存。跳到 G105 前时 A 仍待决。若跳过区间内 B 的独立结束段缺准备记录，默认失败。允许通过 `seekToGtid($g104, onMissingXa: $decide)` 单独核准，未发布前原状态 C 不变，见 S87。

#### S75　定位边界与失败原子性

分别注入无断点、目标已越过、目标未在 H 之前完整出现、文件清理、事件位置断档、跳过区间内 DDL 无法演进、临时存储或最终写入失败。无断点报 `NOT_FOUND`，其余按原因停止。H 后才追加的目标不被本次查找接受。失败后重开仍为原状态。分别在发布前后强杀，重开只见完整旧状态或完整新状态。竞争管理锁失败时不启动第二次扫描。

#### S76　在无法演进的 DDL 后重建

G102 是边界可识别但当前解析器不能演进的单条改表 DDL，G103、G104 是新结构下的两笔行事务。`seekToGtid(G103)` 在 G102 停止。分别从无断点和已有 C、待决 A 开始执行 `reset(afterGtid: G102)`。新位置为 G102 末尾，表结构等于采集值，待决数为 0。重启依次只收到 G103、G104。另测目标为含建表和两条写行的完整日志组，重置后起点位于整组末尾，组内两行均不交付。再以最新完整组 G104 为目标，后续只收到另行追加的 G105。无参数 `reset()` 仍沿用 S39 的最新起点语义。

#### S77　拒绝把最新结构套到旧行

从 C、旧结构和待决 A 开始。G102 后有 G103 写入 `(price=39)`，G104 将 price 改名为 amount。即使类型、列数完全相同，`reset(afterGtid: G102)` 也必须失败，保留 C、旧结构和 A。另测改名再改回、相关库默认排序规则变化、范围不明的 QUERY、目标组不完整、H 至采集开始前新增相关 DDL、采集窗口发生 DDL 或轮转、最终写入失败，均不发布。能明确排除的外库 DDL 位于目标结束后、采集窗口前时不阻止重建。

#### S78　重建后遇到跨起点的 XA

G101 PREPARE A、G102 普通事务、G103 COMMIT A。`reset(afterGtid: G102)` 不重建 G101 的准备段。下次订阅默认在 G103 报 `XA_NOT_FOUND`，允许跳过才确认 G103。改为 `reset(afterGtid: G101)`，从 G102 开始，G103 同样走缺失决策。另从 C 执行 `seekToGtid(G102)`，先交付 G102，再交付 A。执行 `seekToGtid(G103)` 则直接从 G103 恢复 A，定位到与重置相同的下一读取位置，但仍有准备记录。

#### S79　完整标识和定位成本

在同一历史中放入不同 UUID 下相同序号的组、匿名组，以及 8.4 下 `uuid:blue:105` 与 `uuid:red:105`。查找 blue 只命中对应组。分别在文件首、中、尾及跨文件处查找，记录文件数、扫描字节、耗时及峰值内存。先保留顺序扫描结果作为对照。若引入索引，命中、未命中、旧索引遇到日志重建三组都必须与顺序扫描给出相同边界及恢复状态，不能凭命中跳过必要的演进。

<a id="review-xa"></a>

### 三阶段交叉验收 · S81 至 S90

#### S81　第一阶段 · 缺失决策、空事务与停止

P0 已确认，接着两笔外库普通事务尚未刷新，P3 为独立 XA 结束位置。决策回调内调用 `stop()` 并返回布尔 true，合并确认到 P3，下一笔不交付。分别返回 false、null、1、字符串 `'false'` 时均不授权，报 `XA_NOT_FOUND`，重开仍为 P0。抛异常保留原异常。以进入组件的实际返回值判断。未提供回调也不得放行。若之前已定时刷新，保留最近已提交的位置。

#### S82　第一阶段 · XA 冲突、容量和定点删除

已确认 A、B，B 为零行准备段。`getPendingXaTransactions()` 的 `payload_bytes` 等于分支头与全部块的 BLOB 字节数之和，含摘要，B 也大于 0。再次 PREPARE A 报 `XA_ALREADY_EXISTS`，原始 A、B 和位点不变，不进入缺失回调。磁盘写失败仍报 `STORAGE_ERROR`。停订后 `forgetPendingXa($xidA)` 只删本地 A，位点、结构和 B 不变。不存在报 `XA_NOT_FOUND`，锁冲突或写失败不删除。分别验证后来出现旧结束段走 S62、重新使用 A 准备新行后只恢复新行。人工删除会放弃准备数据，须核对该 XID 对应的分支。禁止自动按时间或行数删除。

#### S83　第一阶段 · 刷新后的历史 XA

离线构造 A 在旧表 `price` 下准备，源端已结束 A、改名，订阅尚未读取终态。刷新后恢复 A 仍有 price，普通新行使用 amount。第二阶段再断言 A 的 SQL 使用 price，不自动把旧行写向新结构。应用需匹配目标结构或自行映射。不要假设源端在 A 持锁期间能并发完成同表 ALTER。正常有日志的改表沿用原序演进。

#### S84　第二阶段 · 非默认排序规则定位

S55、S60 增加 utf8mb4 的 0900_ai_ci、general_ci、unicode_ci、bin 和 latin1 的 swedish_ci、bin。分别用单列文本主键和含整数租户列的联合唯一键（后者显式指定两列），构造不同租户同名及二进制排序下的大小写对照行。WHERE 表达式带历史列 COLLATE。预处理与纯文本各自正反执行 UPDATE、DELETE，比较命中行和未触及行，不能只检查是否报 1267。

#### S85　第二阶段 · 空集合与自更新时间

`SET('a','b')` 的空串绑定 `'0'`，a、b、a,b 依次为 `'1'`、`'2'`、`'3'`。缺少原始数值且当前值无法唯一反推掩码时拒绝生成。ENUM 的空字符串无法分辨 0 与合法空成员时同样拒绝。只有生成列不同、自动更新时间未变时先报 `NO_WRITABLE_CHANGE`，不凭自赋值生成空更新。

#### S86　第二阶段 · 操作分类

`CHANGE COLUMN a b INT` 返回 CHANGE_COLUMN，原名 a、新名 b。单独 RENAME COLUMN、MODIFY COLUMN 分别为 RENAME_COLUMN、MODIFY_COLUMN。DISCARD 和 IMPORT TABLESPACE、REORGANIZE 和 COALESCE PARTITION 分别返回 DISCARD_TABLESPACE、IMPORT_TABLESPACE、REORGANIZE_PARTITION、COALESCE_PARTITION。REORGANIZE 保留源分区，COALESCE 保留数量。原文、对象及声明顺序可复查。

#### S87　第三阶段 · 跳转中的缺失决策

C 到目标前依次遇到缺失 A 和健康 B 的 PREPARE。true 允许继续，发布后仅有 B。false、未提供或抛异常时不发布。true 后再注入 DDL 失败，原状态不变，重试允许再次询问。损坏记录始终停止。若 A 的终态就是目标，跳转不提前询问，留给续读。业务回调为 0 次。

#### S88　第三阶段 · 增量暂存与同名分支

原 A、B，结束 A、重新准备同名 A，新建并结束 C。成功后 B 字节不变，A 只含新行，无 C。再让新 A 结束，不能重新看到旧 A。覆盖重复准备冲突、发布写失败、强杀和下次持锁清理残留。比较跳转前后主库，不得将未变化的 B 复制进临时载荷表。

#### S89　第三阶段 · 文件头定位

沿用 S79。三个文件头分别含空集、1 至 100、1 至 200，查找同一 UUID 的 150，先选第二个文件，再验证目标组及其结束边界 E。覆盖标签、首个保留文件之前的目标、空文件、文件头不可用和候选未命中。文件头只缩小查找范围，不能证明目标存在，也不能替代 S73 的结构演进。

#### S90　第三阶段 · 目标库不存在

`DROP DATABASE shop` 后尚未重建时，指定该组的 `reset(afterGtid: ...)` 无法采集库结构，失败保留旧状态。后来重新建库属于目标之后的相关 DDL，依然不能以新库结构恢复旧边界。普通 RESUME 按断点对应的表结构继续读取删除和重建事件。

<a id="scan-cases"></a>

### 有限范围扫描及补充回归 · S91 至 S100

参见[设计 8.6](design.md#finite-scan)。C、B、E、H 的含义沿用 S73。下列失败默认要求重开正式库后位置、表结构、待决 XA 完全不变。定位不触发业务回调。

#### S91　目标组缺失与中断

B=100，声明长度 400，E=500，H=600。物理事件准确结束于 500 才能返回边界。读至 400 后遇到 EOF、轮转、另一组 GTID 或下一事件结束于 510，均报 `HISTORY_MISMATCH`，不能回头继续查找。目标不存在、早于 C、缺少组长度或声明的 E 超过 H，报 `INVALID_POSITION`。已确认断点文件被清理报 `BINLOG_PURGED`，连接故障保留连接异常。

#### S92　心跳和控制事件

到达 400 后插入报告 500 和 800 的心跳，再读到真实结束事件 500，所得边界与无心跳时一致。将结束事件换成 STOP、TABLE_MAP 或行数据，均不得接受。覆盖 QUERY、XID 和 XA_PREPARE 的物理结束边界。遇到混合 DDL 和行事件时，不能按中间的 QUERY 截断。

#### S93　定位和采集间发生轮转

H 在文件 001，P0 和 P1 在 002。分别覆盖真实轮转和无 STOP 的模拟轮转。后者必须由采集后的日志清单证明旧文件最终长度及紧邻后继。H 后追加的 GTID 不能成为目标。E 至 P0 出现影响范围未知、带错误码的 QUERY 或相关 DDL，报 `BootstrapException` 并携带文件和位置。P0 至 P1 轮转仍拒绝。

#### S94　GTID 扩展截断

普通 GTID 的长度前缀为 fc、fd、fe，分别缺少尾部字节，或给出非法、溢出编码，报 `BinlogException`。驱动异常仅作为前因。对照无长度字段、双提交时间扩展和带标签的合法长度，区分缺失和损坏。

#### S95　精确 GTID 匹配

同一 UUID 下 blue:10、red:10、无标签的 10 互不匹配。大小写不同的 UUID 与标签在文件头和事件匹配中语义相同。空串、无效 UUID、非法标签、0、10abc、超过最大序号的输入在启动扫描前拒绝。文件头集合不完整时回到实际事件验证。

#### S96　未命中时的原断点

原断点 C 的源、文件和位置范围有效。固定上限 H 内找不到目标时，报 `INVALID_POSITION`，原断点、结构和待决 XA 不变。无论查找是否经过 C，都不额外请求 C 之前的日志来验证原断点。

#### S97　发布前复核目标组

首次定位 G105 得到 B、E。C < B 时从 C 演进至 B，再继续检查目标组。分别替换 GTID、改变声明组长度、破坏 CRC、截断组尾，均拒绝发布。若完整 GTID、组长度、起止位置和 CRC 校验都通过，不保证识别等长内容替换。成功时发布 B。G105 为 DDL 或 XA 终态时，不能提前应用改表、删除准备记录或触发缺失决策。C = B 时只需验证完整目标并返回原断点，无需创建工作库。

#### S98　四种解码范围

同一物理样本使用 HEADER、GTID、SCHEMA、FULL。文件、位置、类型和物理边界逐项相同。GTID、SCHEMA、FULL 读取组头标识和组长度，SCHEMA 与 FULL 解析 QUERY，只有 FULL 解析行事件体。损坏 CRC 或事件头长度，四种模式均拒绝。按 S79 单列扫描字节、事件数、耗时和峰值内存，不以离线正确性推断性能。

#### S99　清理失败和提交结果

残留 A 无法删除时，后续跳转不得用 B 覆盖 A 的登记，报 `STORAGE_ERROR`。发布成功后清理失败，调用方仍得到已提交的断点，锁正常释放，保留 A 供下一持锁者重试。恢复可删除后再次取得锁，只清除 A 及附属文件。

#### S100　字段和多目标 DDL

补齐 S55、S56、S71。低精度 PHP 配置下有限浮点数可往返，NaN 和正负无穷拒绝。区分 SQL NULL、JSON null 和 JSON 字符串 "null" 的实际参数。所有 SRID 均保留完整前缀和 WKB，无法还原的 ENUM 空值报 `UNSUPPORTED_VALUE`。负 TIME(6) 保留符号和六位小数。多表 RENAME、DROP 保持对象配对和语句顺序。

<a id="recovery-cost"></a>

### 文件定位、结构采集与轮转 · S101 至 S110

以下与 S02、S41、S47、S89、S96 共用源身份与物理边界检查规则。实现见[设计 8.7](design.md#header-search)。

#### S101　到达目标文件后提前轮转

目标为 003:5000。003:4800 处轮转到 004，应在交出该轮转前报 `HISTORY_MISMATCH`，读取 004 的事件数为 0。把结束位置改成 4800，允许准确结束在真实 ROTATE 末尾。初始同名模拟轮转和进入 003 的轮转正常通过。

#### S102　浮点零的符号

有主键的 UPDATE 将 FLOAT 或 DOUBLE 从 +0 改为 -0，变更列包含该列，正反 SQL 分别绑定负零、正零。反向输入交换预期，同号零仍然无变化。按 IEEE 754 字节核对普通和 XA 恢复镜像，不要求源端一定记录只改变零符号的更新。

#### S103　文件头三态和未命中早停

沿用 S89。可信空集为 false，包含目标为 true。非法区间、重叠、重复标识、非法标签、截断或未知编码为 null。最新文件头明确不含目标且扫描至 H 无该组时，不再读取更早的文件体。不为原断点补扫文件。

#### S104　区分起始控制包与物理文件头

分别从位置 4 和 500 请求复制流。格式描述结束于 126。前者按物理事件计入一次，下一条从 126 开始。后者收到补发的格式描述后仍从 500 开始。起始模拟轮转和心跳均不推进位置。显式 GTID 查找可以单独探测文件头，普通恢复不得为此从 4 另开复制流。

#### S105　文件头二分定位

在 100 个有序文件中查找首、中、末尾、首个可读文件之前和 H 之后的 GTID，与逐组读取对照。可信路径最多扫描一个候选文件体，文件头探测次数按对数增长。不同 UUID、标签及序号空洞均按完整标识判定。PREVIOUS_GTIDS 命中不代表可回放。

#### S106　未知文件头和定位失败

探测中遇到缺失或不可信的集合，改用顺序查找。已发现的事件断档、CRC 错误和连接异常继续向上报告。不得根据文件头生成断点或绕过目标组完整性、S96 的失败处理、S97 发布前复核。查找期间新增文件不扩大 H。

#### S107　单连接批量采集

分别采集 1、31、32、100 张基表，混合无主键、多个唯一键、与物理列序相反的联合主键和 GIPK。按[采集契约](#schema-contract)只用一条字典连接。字段及表属性、库默认排序规则、主键清单各查询一次。可选级联检查单列，逐表查询、临时表和辅助连接均为零。V05 另测规模与耗时。

#### S108　连接与采集窗口失败

字典查询在 P0 与 P1 之间完成。分别让字段或主键查询失败、返回找不到表或列的主键成员、窗口核验发现源身份变化、DDL 或轮转。每次均关闭连接且不发布部分结构。首次失败无断点，重置或刷新失败保留原状态。

#### S109　新文件头整体确认

轮转至 003:4，格式描述结束于 126，PREVIOUS_GTIDS 结束于 157。仅收到格式描述时仍保留旧断点，收到集合后一次提交 003:157。重连直接请求 003:157，不回读集合。待决 XA、结构与最近事务时间保持不变。

#### S110　没有集合、空闲与连续轮转

格式描述后插入心跳，不确认新位置。下一条物理事件不是集合时，先确认格式描述末尾，不把该事件混入文件头。若第一笔业务处理失败，从文件头后重试。连续轮转按各自文件确认，未完成的最后一个文件头不发布。原始和具名行读取均不持久化。

<a id="checkpoint-cases"></a>

### 断点合并与恢复 · S111 至 S120

以下 Pn 表示第 n 笔完整事务后的下一读取位置。统计位点 UPDATE 时排除初始快照。第一步覆盖 S111、S112，第二步加入可配置批次。

#### S111　默认交付

连续 3 笔非空普通事务，回调中查询到 P0、P1、P2，依次写入 P1、P2、P3。返回 false 仍计成功。普通空事务和心跳继续满足 S10。

#### S112　跳转工作库

跨过 1,001 笔普通写入，无逐笔或尾部位点 UPDATE。第二组穿插 DDL、XA 准备和结束，工作库只在必要边界更新。最后一笔普通事务的时间必须带入最终断点，位置取已复核的目标组起点 B。目标复核或发布失败保留原库。

#### S113　数量和只读断点

批量 3，时间足够长。连续 7 笔普通事务，回调内看到 P0、P0、P0、P3、P3、P3、P6。正常结束写入顺序为 P3、P6、P7。普通回滚和提交同样计数。批次只保存恢复所需的标量，上一笔行对象可释放。

#### S114　时间和半笔事务

首笔已处理，第二笔只读到 BEGIN。到期心跳携带位置 800，只写 P1 和该笔的时间、GTID。后续空闲心跳零写入。空事务穿插时不推迟首笔期限，也不占普通业务批次名额。

#### S115　正常停止和异常

批量 10，第 2 笔回调中 stop 后正常返回，落盘 P2，不预读第 3 笔。如果回调抛异常，则 P0 保持不变。外部停止只刷新已经完整处理的事务。

#### S116　强杀与回放

批量 3，前 3 笔已持久化，第 4 笔返回后在第 5 笔回调内强杀。重载仍为 P3，依次交付 4、5，正常停止后为 P5。下游对 4 的处理可能重复。

#### S117　结构和 XA 交错

从 P100/V1 开始，批量 100。101、102 普通写入，103 准备 A，104 普通写入，105 改列名为 V2，106 普通写入，107 提交 A，108 普通写入后正常停止。只写 P103、P105、P107、P108。P105 重启重读 106 时按 V2 映射，107 仍用准备时 V1 的字段，提交后删除 A。

#### S118　结束段和缺失决策

普通事务后遇 XA 回滚或明确放弃缺失结束段，直接保存结束段位置，不预写普通事务。前者删除对应准备段，后者不删除任何准备段。拒绝、异常或损坏时不得刷新待写批次。

#### S119　跨文件合并

P1 已处理未落盘，紧接轮转并验证文件头。一次写入新文件头边界，保留 P1 事务时间。下一文件重新计数。文件头尚未完成时遵守 S109、S110，不得提前发布新文件的位置。

#### S120　写入故障和开销

批量 3，在第 3 笔 UPDATE 上注入失败，报 STORAGE_ERROR，P0 保持不变，不调用第 4 笔。解除故障后从 P0 重试，恢复 P3、P4。另按 V08 对比 10 万笔单行事务，排除时间触发时批量 1 和 1,000 分别更新 100,000 次和 100 次，回调顺序、数量、末位点一致。

<a id="disconnect-cases"></a>

### 订阅重连 · S121 至 S130

#### S121　首次连接失败

首次 AUTO 没有断点，源端拒绝 TCP 连接。前两次决策观察 CONNECT 和 1、2，均返回 true。恢复服务后完成首次初始化，只从新起点开始交付。若原本要求 RESUME 且没有断点，直接报 NOT_FOUND，无决策。

#### S122　回调结果

同一传输故障，未注册、返回 false、1 或 null 都向上抛出原异常。回调抛出自定义异常时保留该对象。回调调用 stop 后正常返回，无论 true 还是 false 都不再连接。退出后锁可再次取得。

#### S123　失败计数与心跳

依次发生连接失败、初始化查询超时、收到起始控制包后未读到新事件即断开，次数为 1、2、3。恢复后收到心跳，再次断开为 1。另以真实物理事件代替心跳，结果相同。起始控制包不能清零。以上为同源续读，换源另按 [S260 至 S262](#handoff-payload) 判断。

#### S124　故障来源

业务回调及 onMissingXa 分别抛出与源端相同的网络超时异常，决策次数为 0，异常原样传播。错误凭证、证书错误、CRC、解析失败、SQLite 写入失败、已清理日志及事件位置断档也不得进入断线决策。

#### S125　重试等待与互斥

回调中读取已落盘 P1，同一实例及另一实例尝试管理同一订阅均抛 SubscriptionLockedException。等待期间其他协程调用 stop，回调正常返回后结束，不能多连一次。主动停止不得生成断线事件。

#### S126　批次与中途断开

批量 3，P3 已落盘。4、5 已处理，源连接被断开。决策看到 P3。重连时直接请求 P3，不读 P3 之前的日志。随后依次交付 4、5、6，总序列为 1、2、3、4、5、4、5、6。最终断点为 P6 且可严格恢复。若连接断在半笔事务内，重建后只交付完整事务。

#### S127　默认逐笔与停机改表

已确认 id=1，终止源端复制连接。断开期间写入 id=2，改列 n 为 amount，再写 id=3。重连后只交付 2、DDL、3，前后行分别按 n 和 amount 映射。再次恢复核对最终位点及结构。

#### S128　源端重启与待决 XA

准备 A 后确认普通事务 B。保持订阅并重启 MySQL，等待服务恢复后提交 A。续读不得重发 B，A 只在结束段交付一次，之后待决数为 0。故障期间 SQLite 上的准备记录不能删除。

#### S129　不能回退到首次启动

AUTO 首次尝试已加载 P0，但连接失败。若断点随后丢失，下次必须报 NOT_FOUND。已建立新断点后同样处理。遇 UUID 变化、日志清理或不同历史时按原错误停止，不能在新位置自动采集。

#### S130　接口隔离

未设置 onDisconnect 且未请求停止的订阅遇传输故障立即抛出。events、rows、initialize 和两种跳转不提供自动重连。回调等待期间不持有 SQLite 写事务，放弃、异常及停止后均关闭连接、释放订阅锁。

<a id="runtime-cases"></a>

### 运行边界 · S131 至 S144

#### S131　文件头等待期间刷新旧批次

旧文件 P1 已处理，收到轮转、新格式描述和到期心跳。此时 SQLite 只写旧 P1。后续集合结束于 157，再确认新文件 157。业务批次和纯空批次分别测试。没有后续物理事件时不得发布新文件头。

#### S132　状态码与阶段

查询连接及复制连接握手遇 1053 均报告 CONNECT，采集查询遇同码为 INITIALIZE。1040 只允许 CONNECT，3169 按真实阶段报告，1317 只允许 SUBSCRIBE。用户回调同码错误原样抛出。

#### S133　有限扫描提前结束

P0 < P1，P1 前出现无其他故障依据的 EOF，报 HISTORY_MISMATCH，无重连决策或新断点。换成明确的源端读取超时，允许 INITIALIZE 决策。常驻流 EOF 继续遵守 S128。

#### S134　心跳请求上限

默认 1 秒。批量 3，间隔 200、20、5000 毫秒时上限依次为 0.2、0.1、1 秒。再受超时一半约束。只读入口上限仍为 30 秒。

#### S135　空闲和运行阶段

首次查询 IDLE，位置为空。连接、采集、续读分别可见 CONNECTING、INITIALIZING、SUBSCRIBING。纯心跳只更新心跳时间，不填充业务时间或待写数。普通事务回调可见 PROCESSING，stop 后为 STOPPING，退出后 IDLE。

#### S136　内存位置和确认位置

批量 2，第二次回调观察到已处理 P1、已落盘 P0、待写 1。第三次回调看到 P2、P2、0。保留的第二次快照不随之后的处理改变。读取状态不得写 SQLite。

#### S137　重连观测

P1 未落盘时断线，第一次决策看到 RECONNECTING、P0、P0、0，总重连次数 0，连续失败 1。决定重连后再失败为 1 和 2。实际恢复读取后连续失败归零，总数保留。

#### S138　落盘 GTID

连续带标签 G1、G2，批量 2。首笔返回后 SQLite 保留旧值，第二笔确认后为 G2。后续匿名事务落盘后为 null。更新失败保留原值。空事务、DDL 及普通回滚按各组实际标识更新。

#### S139　XA 与轮转

G100 准备 A，G101 普通写入，G102 结束 A。对应落盘时 lastGtid 依次为 G100、G101、G102。中间轮转和 syncSchema 不覆盖已确认值。明确跳过缺失结束段仍记录该结束段 GTID。

#### S140　管理入口

首次初始化和普通 reset 为 null。跳转到 G105 前，若 G104 为最后一笔纯 DML，保存 G104 而非 G105。重置到 G105 之后为 G105。读取旧格式或无效标识时拒绝恢复。

#### S141　业务事件上限

上限 2，同一 ROWS 内 2 行通过，3 行在第 3 行停止。混合 DDL 和行事件共用计数。下一组重新计数，失败时不回调、不提交。提高上限后可以从旧位置重放。

#### S142　日志字节上限

按真实事件长度计算 BEGIN 到 COMMIT 的跨度 N。阈值 N 通过，N−1 报超限且观测值为 N。夹入心跳不改变结果。超限发生在行事件时先于该事件的行展开。

#### S143　XA 限额变化

超限准备段不入库。先不限额准备 3 行，重启将上限改为 2，终态在加载完整载荷前拒绝，保留原准备记录与位点。恢复限额后允许重新交付。字节限制也检查历史准备段。

#### S144　跳转与异常隔离

工作库演进时同样检查事务上限。超限时正式位置、结构和 XA 保持不变。错误包含实际文件、组起点、阈值和观测值，不能触发 onDisconnect。events 与 rows 不受组装限制。

<a id="buffer-cases"></a>

### 表过滤、缓存和 XA 分块 · S145 至 S158

#### S145　精确过滤

空列表接收全部。包含 t、u 并排除 u 时，同一事务写 t、u、tt，只交付 t。按源端大小写模式判断 T。只读具名行同样过滤，原始流不裁剪。缺 TABLE_MAP 仍停止。

#### S146　未选表的历史结构

仅选 t。创建 u、修改列名、改名为 t 后插入，三条 DDL 仍按原序交付，新行按新列名解码。改回 u 后行不交付。

#### S147　空组、回滚与上限

全被过滤的普通事务零回调，结束后推进。混合组回滚只交付命中行，状态为 ROLLED_BACK。过滤行不占事件额度，物理字节超限仍拒绝。

#### S148　XA 跨过滤规则

只选 t 时准备含 t、u 的 A 和仅含 u 的 B。改为只选 u 后结束 A、B，A 只交付 t，B 无回调且不触发缺失决策。两笔终态均删除对应准备段。

#### S149　独立实例

两个库使用独立 serverId 和 SQLite，共用临时目录。一个停止、失败或清空时另一个的锁、进度和已保留事件均可独立使用。

#### S150　目录与失败

小事务无临时文件。强制溢出至不存在的目录，回调数为 0，原位点不变。改到有效目录重试成功。目录中的其他文件不变。

#### S151　文件集合

低阈值写入多块，正序、重复遍历、交错读取和下标访问结果相同。事务仅回调一次。回调后保留集合仍可读取，释放最后引用时回收资源。

#### S152　逆向预检

多块 A、B、C 的逆向结果为 C⁻¹、B⁻¹、A⁻¹。即使第一块含不可逆 DDL 或缺列，也必须在返回逆向集合前抛出并报告原下标，不泄漏部分结果。

#### S153　异常与强杀

文件写入或读取失败停止。回调抛错、断线、持有缓存时 SIGKILL 均不允许确认未完成事务。重启从原断点整笔重读，不扫描共享目录。

#### S154　跳转缓存

普通 DML 跳转逐行校验并计数，无业务事件缓存。相同阈值下 XA PREPARE 必须保存完整命中行。工作库失败不修改正式库。

#### S155　多块 XA

准备含大量行及二进制、浮点值的分支，关闭再打开 SQLite，提交和回滚均一次交付完整原序。待决摘要的 event_count、payload_bytes 等于实际值，结束后头和块均为 0。

#### S156　不完整准备段

删除中间块、篡改末块、错误顺序或计数均报 INVALID_XA，不回调，不进入缺失决策，位点及分支不变。

#### S157　原子写入与清理

第二块插入失败不留下分支头、块或新断点。终态确认失败保留所有块。人工删除仅删除指定分支，重置与清空移除全部块。

#### S158　跳转中的块归属

工作库读取继承分支，结束后重用同一 XID。发布成功只保留新块，发布中断时旧头、旧块、结构和位点完全不变。

<a id="resume-cases"></a>

#### S159　待决 XA 与未确认批次同时存在

逐笔确认 G100 的准备分支 A 和普通事务 G101。SQLite 保存 A 及 G101 之后的 C。随后以批量 3、刷新间隔 60 秒订阅。普通事务 G102 回调成功后立即断线，未达到刷新条件。分别以允许重连和进程强杀后重启验证。

两条路径均直接请求 C，不回读 G100、G101。G102 再次交付。随后 G103 提交 A，应从 SQLite 恢复准备段，交付一次完整分支，准备 GTID 为 G100，结束 GTID 为 G103。确认后 A 的头和块均清空，位点为 G103 之后。另用 C 的独立副本损坏 A 的一个块，预期处理 G103 时停止并保留 C 和 A，不把损坏当作缺失，也不回扫 G100 尝试修复。此变体中 G102 的重放仍未触发刷新。

#### S160　维护前后如何选择起点

从 C 的列序 `(id, a, b)` 开始，a、b 均为 INT。分别使用独立样本。

| 维护过程 | 预期 |
|---|---|
| 停机后写入 `(1,10,20)`，管理员执行已记录的 `ALTER TABLE t MODIFY b INT AFTER id`，再按新列序写入 `(2,30,40)` | 直接从 C 读。第一行 `a=10,b=20`，第二行 `a=40,b=30`，最终列序 `(id,b,a)` |
| 已追平，暂停写入，未记录的维护仅将 a 改名为 amount，已确认旧 C 仍适用，另一张表存在待决 XA A | 调用 `syncSchema()` 后 C、A 的原始载荷及历史列名不变。恢复写入后新行按 amount 映射 |
| 备份恢复后旧 C 不再可信，维护方已将下游对齐到新基线，核清跨起点 XA 并明确放弃旧进度 | 暂停写入时显式 `reset()`，保存新起点及对应结构，旧待决集清空。再追加一笔标记，续读只交付该笔。没有人工对齐时，不承诺用旧 C 可正确恢复 |

#### S161　默认文件模式首次采集只检查采集窗口

P0 为 943718400。P1 = P0 时，单独初始化不发复制命令，首次流式 AUTO 只从 P0 请求一次。P1 = P0 + 4096 且窗口仅含完整普通行事务时，窗口检查和正式流均从 P0 开始。前者检查 4096 字节，后者按序交付窗口事务一次。若窗口含 ALTER，拒绝发布新快照，不进入正式流。三组在 P0 前的物理日志读取量均为 0。

<a id="vacuum-cases"></a>

#### S162　手动整理 SQLite

准备两笔多块 XA 分支 A、B。结束较大的 A，保留待决 B，记录断点 C、结构 V1、B 的头与块。用已产生空闲页的样本对照维护前后的 `PRAGMA freelist_count`，分别记录主文件和 WAL 大小。

| 操作 | 预期 |
|---|---|
| 结束 A 后继续消费，再停止并等待订阅返回 | 消费、清理 A 和停止均不触发 `VACUUM` |
| 显式调用 `vacuum()`，再从 C 恢复并提交 B | 空闲页减少，C、V1 和 B 保持不变。收到 B 的终态后，完整交付准备时的行并确认 |
| 另一消费者持有订阅锁，或维护时 SQLite 写入失败 | 分别报告锁冲突或 `STORAGE_ERROR`。不改变原恢复状态，故障解除后可重试 |
| 数据库文件不存在，或 `clear()` 后仅保留空库 | 前者不创建数据库，后者可整理已有文件。两者均不建立断点，不连接 MySQL |

<a id="failover-cases"></a>

### GTID Set 与主备切换 · S163 至 S185

下列场景彼此独立。默认按 A、B、C 排列地址，正在消费 A。未注明时启用 GTID 模式并逐笔确认。抓取每个地址的连接、元数据查询和复制请求，记录业务回调及每次 SQLite 提交。失败时重开 SQLite 核对源 UUID、文件、下一位置、D、历史结构、待决头和块。每个场景同时断言活跃消费流峰值不超过 1。

#### S163　集合区间与标签

输入 `A:5:1-3:3-4:8-9,B:2,A:blue:2-3,A:red:2`。规范化后 A 的无标签区间为 `1-5:8-9`，B、blue、red 三组互不合并。加入 `A:7` 后缺 6，再加入 6 合成 `1-9`。`A:1-9 − A:1-5:8-9` 得 `A:6-7`。重复添加同一 GTID 不改变集合。空集与未采集集合必须可区分。

#### S164　协议往返

用 8.0 普通集合及 8.4 混合标签样本核对编码和解码。`A:1-3:5` 的协议区间为 `[1,4)`、`[5,6)`。抓包核对命令、serverId、集合长度和全部区间。截断、非法区间、未知编码和不支持标签的目标都停止，禁止删标签后重试。

#### S165　首次建点与并发写入

文件头集合为 `A:1-98`，99、100 已完整写入，100 的组尾为 P0。模拟同一次状态查询的 `Executed_Gtid_Set` 只到 99。采集期间写入 101、102，P1 在 102 之后。重建期间再写入 103。初始断点必须为 P0 和 `A:1-100`。正式流从 P0 交付 101，确认后重启只交付 102、103。若确认 101 后立即换源，发给候选的集合应为 `A:1-101`。另测采集窗口内改表或轮转，均在重建前拒绝发布。

#### S166　兼容边界

默认模式沿用 S28，同 UUID 直接读，异 UUID 报 `SERVER_CHANGED`。对已有纯文件断点仅修改配置启用 GTID，或将已有集合断点改回文件模式，均拒绝续读且不修改数据库。GTID 模式遇匿名组、缺少组标识或源端为宽松 GTID 模式时停止。文件模式的匿名事务仍按原规则交付。

#### S167　健康期间不访问备用节点

A 持续交付 1,000 笔，另空闲接收 10 次心跳。B、C 的 TCP 连接、查询、复制请求和接收字节均为 0。A 断开后先 `RETRY` 两次，再 `NEXT`。记录尝试顺序 A、A、A、B。只有在 A 的连接释放后才能连接 B，B 成功后不探测 C。

#### S168　候选准入矩阵

旧断点为 `A/binlog.000012:943718400`，`D=A:1-998`。新节点 B 文件为 `binlog.000003`，没有旧文件。下列每行单独执行，B 为最后一名候选。

| B 的 E | B 的 P | 预期 |
|---|---|---|
| `A:1-1000` | `A:1-500` | 向 B 发送 D，依次收到 999、1000。确认 999 后记录 B 的实际文件和 999 结束位置，D 为 `A:1-999` |
| `A:1-998` | `A:1-500` | 等待新事务，只有心跳时零业务回调、零断点改写。追加 999 后只交付该笔 |
| `A:1-990` | `A:1-500` | 缺 `A:991-998`，B 的复制请求数为 0，原断点不变 |
| `A:1-1200` | `A:1-1100` | 缺失必要日志 `A:999-1100`，报 `BINLOG_PURGED`，不发复制请求 |
| `A:1-996:998-1100` | `A:1-500` | 最大序号虽更大，仍缺 `A:997`，不能接续 |

#### S169　多 UUID 和标签不能按最大序号比较

`D=A:1-8,A:blue:1-3,B:1-2`。候选只有 `A:1-10,A:red:1-3,B:1-2` 时缺整个 blue 区间。补齐 blue 后若 P 含 `B:3` 且 E 已有该组，仍须拒绝。候选自身 UUID 不替换任何事务标识的 UUID。

#### S170　落后、耗尽和停止

A 断开后返回 `NEXT`。B 缺 991 至 998，C 有 1 至 1000 且仅清理到 500，应关闭 B 后连接 C，只在 C 拉流。若 C 也落后，返回候选地址及缺失集合，保留原断点，不循环探测。B 遇认证失败、清理了必要日志或 CRC 错误则立即停止。`STOP`、回调抛错和等待时主动停止分别按 S122、S125 验收。

#### S171　VIP 换源与身份竞争

同一地址重连后 UUID 从 A 变为 B，按 S168 检查。若检查时连接到 B，正式复制连接却到 C，必须在发出复制命令前停止。另测 B 在检查通过后清理必要日志，复制命令拒绝时不改写断点，不尝试时间戳或最新位置。

#### S172　批量确认与断线

批量 3，已持久化 `A:1-3`，4、5 已回调，尚未到刷新时间。切换请求只发 `A:1-3`。B 重放 4、5 并交付 6，完整回调顺序为 `1,2,3,4,5,4,5,6`。提交后 D 为 `A:1-6`。再测切换前 6 只读到 BEGIN，结果相同。

#### S173　准备段跨节点

A 上 100 准备 X，101 为普通事务且已确认。B 已复制两组，并有 `B:1` 作为 X 的终态。请求 D 含 `A:1-101`，不得重放准备段和 101。分别以提交、回滚结束，完整历史行仅在终态交付一次，准备标识 `A:100`、终态标识 `B:1`。成功后 D 新增 `B:1` 并删除 X。回调或 SQLite 失败时 X、旧源和 D 一起保留。

#### S174　跨节点列名与过滤

A 上表为 `t(id,n)`，D 为 `A:1-20`。B 已复制来源 A 的 21 至 26，其中 21 写入 `n=37`，22 改名为 amount，23 写入 `amount=38`，24 为外库写入，25 为被过滤表写入，26 为空组。回调只有 21、DDL、23，字段依次为 n、amount。正常刷新后 D 为 `A:1-26`。若在 22 确认后停止，再次恢复从新结构开始。

#### S175　候选连接到首次落盘之间的崩溃

分别在 B 通过检查、收到文件头、收到心跳、半笔事务、业务回调返回未刷盘、首次 SQLite 提交前后终止进程。提交前只能读到 A 的完整旧状态，允许回调重复。提交后必须读到 B 的完整新状态，重启优先连接 B，按 B 的实际文件位置直接续读。不能出现 B 的 UUID 配 A 的位点。

#### S176　管理操作

D 为 `A:1-100`，101 为 DDL，102 准备 X，103 普通写入。`seekToGtid(A:103)` 发布 103 前的结构及 X，D 到 102。用独立副本 `reset(afterGtid: A:103)`，源端已到 110 且后续结构适用，发布的 D 只到 103，待决集为空。`syncSchema()` 不改变 D。`clear()` 后集合与断点均不存在。

#### S177　GTID 流的物理位置

候选文件头结束于 157，服务器省略已覆盖组后首个未覆盖 GTID 从 900 开始。首组结束于 1100，收到心跳或只读到 900 时不能确认 900。成功处理完整组后才可发布 1100。将组内事件断开 1 字节、再次发送 D 中的组或在后续组间制造无依据跳跃，均停止，不确认异常组。

#### S178　同节点、只读与管理入口

同 UUID 恢复仍只发一次以 C 为起点的普通复制命令。`events()`、`rows()`、独立 `initialize(RESUME)` 和 `syncSchema()` 不遍历候选。只读流结束后 D 不变。换源前没有可用断点的 RESUME 仍报 `NOT_FOUND`。首次 AUTO 在发布前遇传输故障并选择 NEXT，须在候选重新执行完整采集。

#### S179　轮转、再次切换与切回

A 切到 B 后先确认 `B:1`，再轮转。轮转只更新 B 的文件位置，D 不变。A 恢复上线不触发回切。随后 B 断开，A 缺 `B:1` 时拒绝。A 追平后重新选择 A，要求发送同时含 A、B 两个来源的 D。旧文件与新文件同名也不能复用其他节点的偏移。

#### S180　切换期间的锁与故障分类

回调等待和检查候选期间，其他消费者不能取得相同 SQLite 的订阅锁。候选握手超时按 CONNECT 计数，读取集合的网络中断按 INITIALIZE 计数。候选集合不满足条件、XA 块损坏、DDL 无法演进或存储失败都不进入网络重连循环。停止后锁释放，无后台连接。

<a id="gtid-baseline-cases"></a>

#### S181　现有权限与有效空集

MySQL 8.0、8.4 分别使用具备现有复制、状态查询和表结构读取权限的账号，不授予 `BACKUP_ADMIN` 或 `log_status` 表访问权限。分别执行无断点的 `initialize(AUTO)`、首次 `subscribe()` 和无参 `reset()`。三者都能建点，查询记录中访问 `log_status` 的次数为 0。用独立样本让文件头携带合法空集，P0 = P1 且紧接文件头。SQLite 保存空集，区别于文件模式的 NULL。随后追加 `A:1`，只交付一次。

#### S182　全实例集合与跨起点 XA

8.4 文件头为 `A:1-3:5,B:1`，更早文件均已清理。本文件依次含外库组 `A:6`、被过滤组 `B:2`、DDL `A:blue:1`、空组 `A:blue:3` 和准备 X 的 `A:7`，P0 恰在准备组末尾。预期 D0 为 `A:1-3:5-7,A:blue:1:3,B:1-2`，保留两个空洞。结构含 DDL 结果且不重复应用。历史回调、行解码和待决块写入均为 0。起点后 `A:8` 提交 X，按 S61 至 S63 处理缺失准备段，未经授权不得确认 8。

#### S183　无法证明基线时停止

分别注入文件头集合缺失、区间截断、未知编码、匿名组、组长缺失、组内断档、CRC 错误、P0 落在组中和未到 P0 就收到正常 EOF。即使状态查询给出非空集合也必须停止，不启动正式流。另测重建前目标文件已清理，报 `BINLOG_PURGED`。首次建点失败后无断点。用已有断点执行无参重置及指定 GTID 重置时，对相应目标文件重复适用的故障注入，旧位点、集合、结构和 XA 头及块均不变。

#### S184　重建中断与原子发布

A 上重建到一半发生读取超时，首次 AUTO 的 `onDisconnect` 收到 INITIALIZE。选择 NEXT 后在 B 重新取 P0、采集结构、检查窗口并重建，不能拼接 A 的部分集合。分别在无参 `reset()` 重建途中、SQLite 提交前和提交后强杀。前两次重开只见完整旧状态，提交后只见新 P0、D0、结构和空待决集。另以 S176 的 103 为目标重置，核对同一重建规则只累计至 103，后续结构检查不纳入 104 至 110。

#### S185　大文件建点与续读成本

取 `P0.position = 943718400`，P0 = P1。按一次成功尝试计，单独初始化或无参重置各从位置 4 请求一次，处理起始文件的 943718396 字节，其他文件读取量为 0。首次流式 AUTO 另从 P0 打开正式流。改为 P1 比 P0 多 4096 字节普通事务时，先从 P0 检查 4096 字节，再重建至 P0，最后从 P0 正式交付。每次建点只提交一次初始断点。

已有断点后，分别重启、同源重连及按 S168 换源。前两者直接请求 C，C 之前的物理日志读取量为 0。换源只发送已提交的 D，不请求任一节点的文件前段来重建集合。默认文件模式对照 S161。

<a id="special-event-cases"></a>

### 特殊 Binlog 事件兼容性 · S186 至 S191

以下为目标行为。默认使用同一源、同一文件，P0 和 P1 分别为采集结构前后的下一读取位置。位置为示意值，实测取事件的真实边界。扫描期间不交付业务数据。每个失败样本都要重开 SQLite，首次无新断点，已有订阅的源、位点、结构、待决 XA 和已保存的 GTID 集合均不变。

#### S186　普通写入之间发生视图变更

读取 `orders(id,amount)` 前 P0 为 1200。采集窗口内依次写入以下三组，P1 为 2000。

| GTID | 日志内容 | 组尾 | 正式订阅的预期回调 |
|---|---|---|---|
| A:100 | INSERT id=1，amount=37 | 1500 | INSERT，金额 37 |
| A:101 | BEGIN → VIEW_CHANGE → COMMIT | 1700 | 0 次 |
| A:102 | UPDATE id=1，amount=38 | 2000 | UPDATE，金额从 37 变为 38 |

无断点时分别执行独立初始化和首次订阅。初始断点为 1200，列序保持 `(id,amount)`。正式流从 1200 开始，依次回调 100、102，刷新后断点为 2000。移除 101 后仍得到相同的两次回调。只读 `events()` 可看到实际存在的 101，`rows()` 只输出两条业务行，两者都不确认进度。

#### S187　视图变更的确认与重启

从 S186 中已确认的 1500 开始。读到 VIEW_CHANGE、尚未读到 COMMIT 时断线，恢复仍请求 1500。完整读完 101 后，按 S10 的空事务规则触发刷新，断点为 1700，零业务回调，原待决 XA 不变。此时重启只交付 102。再测未刷新就断线，重读 101 仍无业务回调。

启用 GTID Set 时，初始 D0 为 `A:1-99`。在 1500、1700、2000 分别确认后，D 依次为 `A:1-100`、`A:1-101`、`A:1-102`。另以 1700 为首次起点重建，D0 必须包含 101。视图变更事件本身不单独生成 GTID。

#### S188　不完整或夹杂业务操作的视图变更组

对 S186 的 101 分别去掉 BEGIN、重复 VIEW_CHANGE、夹入行事件、夹入 ALTER、把 COMMIT 换成另一个 GTID，或让 P1 落在 COMMIT 之前。每次均拒绝采集。另测完整 101 前后同一窗口内出现 DDL、XA、未知事件、CRC 错误、位置断档或轮转，仍须停止。视图变更不能使相邻操作免于检查。

#### S189　事务上下文与未知事件

在采集窗口分别放入未经样本验证的 `TRANSACTION_CONTEXT`、`IGNORABLE` 和未知类型，均拒绝发布。取得真实事务上下文样本后，按其实际位置回放。只有已验证的上下文可继续检查所属事务。普通写入应保留原行和组尾，换成改列语句仍须拒绝采集。只读到上下文不能确认事务。未观察到的格式保持待采样。

#### S190　管理入口与源身份

- 无参 `reset()` 使用 S186 的窗口，成功后起点为 1200，按重置契约清空旧待决集。`syncSchema()` 使用同一窗口，成功后只刷新结构，原 C、集合和待决 XA 不变。
- `reset(afterGtid)` 以 100 为目标，分别让 101 落在目标结束位置 E 至 P0 之间和采集窗口内。两者都只发布 E = 1500。将 E 之后、P0 之前的 101 换成相关 DDL 时拒绝重置。
- 让采集连接与扫描连接实际落到不同 UUID。即使文件同名且事件完整，也放弃本次采集。单独的 VIEW_CHANGE 不触发换源、选主或 `onDisconnect`。

#### S191　不同版本的成员加入与普通写入

按 [V06](#special-event-workload) 实测。集群成员加入前后各提交一笔可识别的普通写入，核对两笔均按序交付。捕获完整视图变更组时按 S186、S187 对账。没有该组时不合成事件、GTID 或回调。只有确实进入采集窗口的样本才能计入对应兼容性验证。

<a id="subscription-callback-cases"></a>

### 订阅回调注册 · S192 至 S197

各例独立运行，默认逐笔确认。分别记录进入哪个回调、事务 GTID 或断线次数，结束后重开 SQLite 核对已提交位置。A、B 表示两套可区分的处理方法。

#### S192　链式调用和最小订阅

分别用单独设置和链式写法注册。每次 setter 返回值均与原实例严格相同，注册期间连接、锁和断点写入次数为 0。只设置事务回调即可用默认 AUTO 建点。随后 G1 提交、G2 回滚且均有订阅事件。回调依次收到 `G1/COMMITTED`、`G2/ROLLED_BACK`。第一笔返回 false，第二笔请求停止并正常返回，最终断点在 G2 之后。

#### S193　缺少事务回调

只设置两个可选回调，在无断点的 AUTO 和已有断点的 RESUME 下分别调用订阅。均抛 `LogicException`，状态保持 IDLE，不取锁、不连接、不创建或改写 SQLite，两个回调调用次数均为 0。补上事务回调后，同一实例可正常订阅。未设置回调不影响独立初始化和只读迭代。

#### S194　覆盖、清除与实例隔离

同一实例依次注册 A、B，分别触发事务、缺失 XA 和传输中断。每类只调用 B 一次，A 为 0 次。在下一次订阅前对两个可选 setter 传 `null`，独立重放缺失 XA 和断线，分别报 `XA_NOT_FOUND` 和原传输异常，不跳过、不重连。事务回调仍为 B。另建实例执行 RESUME，未注册时符合 S193，不能从配置或断点继承 B。

#### S195　运行中修改与重连

用 A 启动。在 G1 的业务回调内把三项注册都换成 B，正常确认 G1 后断线。仍调用 A 的断线决策，返回 true。重连后遇到缺失准备段的 G2，仍由 A 核准跳过。G3 仍由 A 处理，调用 `stop()` 后正常返回。预期顺序为 `A(G1) → A(断线 1) → A(缺失 G2) → A(G3)`，B 调用次数为 0。再次显式订阅，断线、缺失决策及业务事务均使用 B，连续失败次数重新从 1 开始。

#### S196　停止、异常与再次启动

同一实例只注册一次。首次 RESUME 在 G1 回调中请求停止并正常返回。再次 RESUME 时 G2 回调抛出指定异常，原异常向上传播，断线决策次数为 0，锁释放，断点仍在 G1 后。让同一回调下次正常返回，再次订阅只重放 G2。另用独立样本在订阅结束后 `clear()`，显式 RESUME 报 `NOT_FOUND`，省略模式时按 AUTO 重新建点，注册仍保留。

#### S197　跳转授权与订阅隔离

C 之后的 G1 是缺失准备段的独立终态，G2 为普通事务。订阅的缺失回调 A 返回 true。调用 `seekToGtid($g2)` 仍报 `XA_NOT_FOUND`，C 不变，三个订阅回调均未调用。显式传入跳转回调 B 并核准后只调用 B 一次，发布 G2 前的位置。再次订阅，G2 交付后遇到另一个缺失终态 G3，只有 A 作出决策。另测跳转期间发生传输中断，原异常直接上抛，订阅断线回调调用次数为 0。

<a id="refactor-cases"></a>

### 启动、换源和原子确认 · S198 至 S209

对照 [内部职责](design.md#refactoring)。不增加配置开关，不迁移断点。涉及发布失败的样本重新读取正式 SQLite，核对位置、表结构及待决分支。

#### S198　第一批 · 换源复用结构

A 的断点含 5,000 张表，B 首个未覆盖组从 900 开始。候选和 A 的同名表、列对象应相同。在 B 的工作副本将 t1.n 改名为 amount，A 以及另一份重放仍得到 n。切换位置不重新解码 5,000 份表定义。

#### S199　集合只解析一次

D 包含 1 万个互不相邻区间和一个标签。一次断点加载只解析一次本地 D，候选准入和复制请求复用该集合。修改工作集合补齐一个空洞，快照及再次编码的请求仍有该空洞。断线后重新加载，不跨尝试复用未落盘进度。

#### S200　旧位置校验与批量开销

A/1:500 切至 B/1:900，前三笔的组尾分别为 1000、1100、1200。批量 3，前两笔未到期时写入次数为 0，第三笔提交一次。旧位置或旧 UUID 不匹配时回滚整次写入。另按 S173、S175 验证首次回调和首次写入失败后仍保留 A。

#### S201　第二批 · 启动入口隔离

AUTO 无断点采集 P0，有断点按 RESUME。RESUME 缺断点在连接前报 NOT_FOUND。同源恢复只发以 C 为起点的复制请求，独立 initialize 不发复制请求。不同 UUID 的管理入口报 SERVER_CHANGED，只有订阅允许进入候选准入。

#### S202　采集窗口和重置范围

指定目标结束位置 E，E 至 P0 有外库 DDL 可继续，改订阅表则停止。P0 至 P1 出现相同外库 DDL 仍须拒绝。窗口内的独立视图组沿用 S186 至 S191。重建集合只计到 E。

#### S203　结构刷新保留进度

C 在旧文件，源端已轮转。syncSchema 只换表定义，保留 UUID、地址、文件、位置、时间戳、最近 GTID、集合及待决 XA。采集连接身份不一致时不得发布。

#### S204　第三批 · 选源期间停止

A 断开后 NEXT，在检查 B 期间调用 stop。即使 B 落后，也不连接 C。B 合格但尚未拉流时同样停止，不发送复制请求。回调正常停止仍按 S125、S126 处理。

#### S205　候选与重试边界

A 断开、B 落后、C 合格。只在 C 拉流，原 Config 仍指向 A。RETRY 不授权跳过落后节点，NEXT 耗尽后不循环。回调注册在切换与重试期间保持不变。

#### S206　轮转及起始跳跃

按 S177 省略已覆盖的前段，首组前只允许有依据的轮转。重复真实轮转、错配模拟轮转和首组内 1 字节缺口均拒绝。普通恢复始终从 C 严格连续，沿用 S109、S110。

#### S207　第四批 · 同一事务发布

DDL、XA 准备和终态分别在位点写入前注入 SQLite 失败。结构、分支头、事件块和进度均回滚。仅有 DML 时不重写表结构，延续 S111 至 S120 的批次策略。

#### S208　跳转失败和同名 XID

工作库结束继承的 X 后再准备同名 X。发布中途失败，正式库仍为旧 X、旧列和旧位点。成功时仅有新 X，对应目标前的列和 D。临时库清理沿用 S91 至 S100。

#### S209　大型 XA 只在恢复解码时检查镜像

将缓存阈值降到 1 字节，准备多块 XA。恢复时每块仅解码一次即可判断镜像完整性，进入回调前不为镜像检查重读临时文件。严格模式拒绝旧的部分镜像。若后续块同时损坏，优先报告 INVALID_XA。两种失败均不交付、不删除准备记录。

另用三个各含一行的事件块，恢复阈值设为 512 字节。第一块先留在内存，第二块触发写文件。检查首块重新编码后还原的事件与原事件相等，第二、三块与 SQLite 中的原始字节相同。正向读取 id 为 1、2、3，反向从 3 开始。

<a id="seek-cost-cases"></a>

### 跳转、传输和运行状态 · S210 至 S218

详见[数据流和工作库](design.md#seek-cost)。C 是原断点，B 是目标 GTID 的开始，E 是该组结束后的下一读取位置。

#### S210　第一批 · 跨文件边界

文件 001 的事件恰好结束在偏移 300，目标 B 是 002 的 300。只有 002 的该边界才截断演进流。按 C 至 E 只做一遍连续性检查，独立迭代前缀无需订阅会话。前缀中保留轮转和文件头，目标组的行及 DDL 都不进入组装器。

#### S211　目标组独立复核

目标组 B=300、E=450。在目标中加入心跳不改变结果。首事件标识不同、声明长度变为 151、物理缺口 1 字节、提前 XID、跨文件、缺组尾或组尾类型不符均停止。工作库不得发布。成功只确认到 B，目标 GTID 不进入已处理集合。C=B 时仍直接返回原断点。

#### S212　重置只判断 DDL 范围

E 至 P0 遇到第一条 QUERY 时，范围判断只需订阅库、大小写模式和语句上下文。对 5,000 张表不额外构建第二份仓库或解析 GTID 集合。默认库为外库但显式修改订阅表时拒绝重置，反向情况允许。混合 DROP 保留订阅项，跨库 RENAME、LIKE 和 EXCHANGE 仍按原规则拒绝。P0 至 P1 继续使用更严格的采集窗口规则。

#### S213　第二批 · 无 DDL 跳转

已有结构 t(id) 和集合 A:1，连续跳过 1,001 笔普通写入以及一条外库 DDL。最近 GTID 应为 A:1003，集合为 A:1-1003。另按 S112 穿插空事务。工作库不复制表定义，发布不对正式 cdc_schema 执行 INSERT、UPDATE、DELETE，返回和重开所见的结构与 C 一致。最后完整组时间、GTID、集合及 B 仍正确。用禁止结构写入的触发器验证。

#### S214　首次 DDL 与原子发布

跳转中先准备 XA，再把 t.id 改为 n，随后增加 amount。首条需要持久化结构的 DDL 在工作库初始化一次原结构，第二条继续演进。正式库发布前仍为 id，发布后为 n、amount。另测删除最后一张表，空结构必须覆盖原结构。首次初始化、发布或目标复核失败时，重开正式库仍为旧结构、旧位点、旧分支。

#### S215　XA 结束段只校验

设置 1 字节缓存阈值，已有 3 块待决分支，指定不可创建文件的事件缓存目录。跳转经过 COMMIT 或 ROLLBACK 时逐块校验并释放，不新建事件文件，不调用业务回调，发布后移除对应分支。正常订阅仍必须能构建交付集合。跳转中新出现的 PREPARE 仍保存完整载荷。

#### S216　跳转不能放宽 XA 校验

分别注入超限、缺块、首块缺列、缺列且末块损坏。沿用 S141 至 S144 和 S209 的异常顺序，损坏优先于缺列。失败保留 C 和正式分支，不触发缺失决策。仅确实缺失的 XID 可由本次跳转显式授权跳过。同名重用沿用 S208。

#### S217　第三批 · 传输故障归因

采集连接建连报 1040，另测建连成功后字典查询报 1040。前者归 CONNECT，后者不重试。1317 只在正式续读阶段可重试。启动包装保留异常链，断线回调取得原抛出对象。业务回调抛出同类型、同文案错误也不得进入断线决策。

#### S218　监控状态和确认边界

初始落盘 500，批量 3。第一笔结束 661，下一笔回调内状态 PROCESSING，处理位置 661、落盘位置 500、未刷新 1。断线等待时状态 RECONNECTING，两个位置都回到 500，未刷新为 0。允许重试后重连次数加一，握手和初始格式描述不清零连续失败次数，同源续读的首个有效心跳清零。停止优先显示 STOPPING。

<a id="access-cases"></a>

### 访问成本、消费模式与模块分工 · S219 至 S226

设计见[第 12 节](design.md#access-design)。公开订阅接口、事务语义和 SQLite 确认时机保持不变。XA 载荷版本见[缓存契约](#buffers)。

#### S219　连续下标读取

分别以 1 字节、16 KiB 和 256 KiB 阈值写入 2,000 行，id 为 0 至 1,999。正序下标、倒序下标与 foreach 的 id 总和均为 1,999,000。冷启动单向遍历每块至多解码一次。下标读取只保留最近一块，不建立随块数增长的内存索引。单个超大行仍可超过软阈值。

#### S220　交错遍历和读取失败

同一集合同时正向和反向迭代，穿插读取首尾、中间及相邻块，迭代次序不变。含 DDL 时沿用原对象。负下标、等于 count 的下标均越界。损坏未缓存块时读取失败，不能返回旧块数据。异常离开回调后断点保持不变。顺序遍历和 XA 写入仍独立校验文件。

#### S221　GTID 转换

普通 A:7 与带标签 A:Blue:7 分别进入独立区间，后者规范为 A:blue:7。由已解码组头生成的标识与文本入口解析结果一致。订阅、建点和切换保留重复组、匿名组、组长与终点检查。非法文本继续由文本入口拒绝。

#### S222　订阅与跳转

同一输入含普通行 id=1、改列和 XA PREPARE id=2。订阅交付普通行和 DDL，准备段不回调。跳转跳过普通行缓存和普通批次写入，仍校验镜像、计数和限额，应用 DDL 并保存准备段。重开后终态仍可交付 id=2。消费目的由内部入口确定，与是否注册回调无关。

#### S223　XA 来源和交付

原库 XID a 含 id=1。工作库先结束 a，再用 a 准备 id=2。发布后只保留新分支，正常订阅结束时只交付 id=2。另在发布前结束新分支，发布后 a 不存在。原库与工作库均按命中的头选择块，跳转只校验，订阅构建集合。缺块、镜像、限额和失败回滚沿用 S214 至 S216。

#### S224　有限扫描和缓存隔离

定位、重置和结构校验共用有限扫描，跨文件同偏移沿用 S210、S211。Binlog 不直接引用复制连接、运行编排或 SQLite。事务缓存可独立于 SQLite 完成写入、正反读取和逆向构建。保留 S149 至 S154 的匿名文件回收和失败语义。

#### S225　查询连接生命周期

字典采集只使用一条查询连接，成功、查询异常、身份不符和建连失败时均释放资源。连接与查询的故障归因仍满足 S217、S218。复制流继续独立建连、关闭。

#### S226　模块迁移回归

公开入口和回调参数的命名空间不变。按[目录约定](design.md#access-design)从 AbstractInterface 加载 EventDataInterface 和 DdlStatementInterface。回放日志时有内容的事件体实现前者，DdlParser 返回的语句实现后者，单表判断保持原有结果。迁移后从空进程按 PSR-4 加载，单元测试及文档链接检查通过。核对无旧内部类引用，直接恢复、跳转、主备切换和断线重连沿用原场景。

<a id="metrics-cases"></a>

### 事务时间与订阅指标 · S227 至 S235

#### S227　普通和匿名组头

构造 last_committed=0、sequence_number=8 的普通组，源时间 1,700,000,000,123,456 微秒，仅写一次时间。两个时间相等，getTimestamp() 仍取组尾事件秒数。匿名组带两个时间时分别读取，GTID 仍为 null。物理字节等于组头至组尾的原始事件长度之和。

#### S228　带标签组和缺失信息

带标签组分别有、无原始时间字段，保留标签、组长和两个逻辑时钟。随后无组头事务不能继承上组信息。仅有标识、没有时间、时间为 0 的样本不产生虚假延迟。显式声明第二时间却截断时停止。

#### S229　两阶段 XA

准备段和终态使用不同的 GTID、时钟和时间。准备完成后仅计一组，终态恢复后回调仍保留准备行和 prepareGtid，时间、字节、逻辑时钟都只对应终态。两段各用事件文件时溢出计数为 2。零行分支或授权跳过的缺失终态不增加回调和行数。

#### S230　延迟采样和空闲

原始提交 10,000,000、当前节点提交 11,000,000、本地完成 12,345,678，延迟为 2,345,678 微秒。心跳后不变。源时间领先本地 50 微秒时返回 -50。下一组无时间则提交时间和延迟均为 null。

#### S231　物理事件与心跳

依次送入模拟轮转、起始格式描述、心跳、普通组、真实轮转和新文件头。前 3 项计 0，后续按原始事件长度求和，心跳只更新活动状态。GTID 换源时交还首组只计一次。

#### S232　交付与处理

一组 DDL、两行普通写入、一组纯过滤事务、一行回滚依次完成，处理数 4、回调数 3、交付行数 3。回调内当前事务尚未计入交付。读取计数无需再次遍历文件集合，保留旧快照可独立核对。

#### S233　耗时与失败

批量阈值 3，第一笔正常返回后回调耗时非负，尚无位点耗时。刷新后有非负写入耗时。回调异常不计该次交付，写入失败不更新成功耗时或处理数，已返回的回调仍计交付。异常保持原类型和原断点。

#### S234　重连和重放

未落盘的一行成功回调后断线，状态退回旧位点，接收、处理和交付计数保留。重连重放该行后，交付数和处理数均为 2。退出后再次调用 getState 返回 IDLE、计数 0、时间及耗时 null。

#### S235　观测成本

读取状态不打开连接、不读 SQLite、不中断回调、不保存行对象。阈值 1 字节强制文件缓存，已处理集合释放后仍可读取所有计数。耗时只断言可用性和更新时机，不使用机器相关的性能阈值。

<a id="extended-cases"></a>

### 过滤、定位与协议兼容性 · S236 至 S247

| 场景 | 操作及验收 |
|---|---|
| S236 正则 | 按上例，users 和 orders_202601 命中，orders_202401、orders_1 不命中。仅配置排除时其余均命中。无效表达式、匹配运行错误不得静默丢行 |
| S237 改名与 XA | 影子表改为匹配名后新行进入订阅。只在 TABLE_MAP 判定，DDL 正常演进。准备后改为排除再重启，旧分支仍交付原行 |
| S238 文件定位 | 假定组头、BEGIN、TABLE_MAP、写行、XID、下一组头分别在 1000 至 1500，每次递增 100。只允许 1000 和 1500。匿名、带标签和普通组都按实际物理长度验证，截断、文件尾和倒退不发布 |
| S239 跨文件 | 改列、准备 A、轮转、写入 7、提交 A。跳至写入组后断点在 7 之前，重启先交付 7 再交付 A。失败时重开仍见旧列、旧断点和旧分支 |
| S240 压缩 | 普通组和压缩组交替。GTID 和载荷计两个物理事件，展开两行只回调一次，位点等于载荷末尾。跨块事件、压缩 XA、采集扫描、跳转和重启共用外层边界 |
| S241 压缩失败 | 未装扩展、未知算法、块或校验尾截断、声明长度不符、嵌套载荷、提前结束、尾部污染均不得交付该组。非压缩流无需扩展 |
| S242 局部 JSON | 同一行多 JSON 列混合差异和全量，同一事件多行分别读取标志。对 [1,3] 在下标 1 插入 2，再删下标 0 得 [2,3]。保留对象键、空容器、大整数和定点精度 |
| S243 无法还原 | 旧值缺失、SQL NULL、父路径不存在、替换或删除目标不存在、非法路径或差异长度不符均停止。数组插入按 S268 处理。完整替换仍走正常镜像规则，JSON null 与 SQL NULL 区分 |
| S244 协议组合 | 压缩组内局部更新 age 从 20 到 21。交付完整文档，反向事件恢复 20，SQL 参数与行一致，重启不重投已确认组 |
| S245 字符集 | 核对 GBK、Big5、latin1 等原始值与 MySQL HEX，非 ASCII 标识符、枚举、改名重排后续读核对历史列序。不能可靠解析的客户端字符集应明确失败 |
| S246 在线改表 | 复制旧行到影子表、交换表名、删除旧表。精确订阅原名时不交付影子表历史行，切换后新行按新增列解码。全表模式可见复制行。分别在交换前后重启 |
| S247 工具验证 | 分别执行 gh-ost 和 pt-online-schema-change。工具退出成功、最终字典一致、交换后标记行只交付一次才算通过。缺少工具时单独列出跳过项 |

<a id="lifecycle-cases"></a>

### 消费顺序、缓存与交付 · S248 至 S259

[生命周期设计](design.md#lifecycle)适用于订阅和跳转。保留 events() 的物理流、rows() 的具名行流和原有同步回调。检查失败不确认失败组。时间、字节和恢复位置统一取物理日志。

| 场景 | 输入和应观察到的结果 |
|---|---|
| S248 轮转 | 新文件格式描述止于 126。心跳期间无新边界。集合止于 157 则校验通过才发布 157。无集合而下一条是 GTID 时发布 126，组头仍处理一次。集合缺失必要 GTID 时保留旧文件 |
| S249 物理限额 | GTID 加载荷共 N 字节。上限 N 时允许展开，N−1 时在解压前报 TransactionLimitException，即使算法不可用。无回调、无写入。普通和匿名组、跳转沿用同一口径 |
| S250 事件归类 | 普通与带标签 GTID 均有标识，匿名只有组头。PARTIAL_UPDATE_ROWS 属于更新，未知类型不得自动进入采集白名单。压缩帧尾校验失败不发布内部终态 |
| S251 空闲释放 | 文件阈值 1 字节，分别用 XID、QUERY COMMIT 和 ROLLBACK 结束。回调未保留集合时，下一次请求输入前弱引用失效。显式保留时跨心跳仍可读。上一行大字段不进入下次等待 |
| S252 语句范围 | 同一 ROWS_QUERY 覆盖两张表、多次 ROWS，末条被过滤且带 STMT_END_F。下一语句无来源 SQL，复用表 ID 时只用新映射，遗漏新映射应失败 |
| S253 来源共享 | 100 行、5,000 行分别共享 300 KiB 来源 SQL，覆盖 16 KiB 和默认缓存预算。编码流中完整 SQL 每语句恰好一次，每行 getSql() 原文一致。两条文本相同的独立语句分别计费 |
| S254 文件访问 | 跨块语句末行开始倒序、跳读首尾、与正向交错，SQL 和行号一致。原始 SQL 损坏时未缓存读取失败，沿用 S219、S220。无 SQL 的块维持原有读写语义 |
| S255 XA 恢复 | 多块共享来源，准备后重开 SQLite。分别恢复到内存和文件，切换介质时跨块引用仍有效。终态删除记录后集合仍可读。缺少来源、损坏、版本不匹配按 INVALID_XA 处理，不触发缺失分支决策 |
| S256 元数据 | XA 准备与结束使用不同 GTID、位点及时钟。恢复仅补入准备 GTID 和行，文件、时间、序号、依赖和跨度来自终态 |
| S257 交付 | 准备段不回调。零行准备段在终态正常删除，已授权跳过的缺失终态只推进进度。回调抛错保留原分支和断点。跳转不发业务回调 |
| S258 局部 JSON | 同一事件交替完整替换、局部差异和 SQL NULL。只有差异列需要旧文档树。旧值和新值保留精度，后一行不得复用上一行的变化 |
| S259 正常停止与异常 | 回调请求停止时确认当前完整事务，组装中停止只刷新此前完整组。解码或回调异常不补写待确认批次。沿用 S125、S126、S207、S222 |

<a id="handoff-payload"></a>

### 换源、载荷完整性与内存限制 · S260 至 S269

[设计与处理顺序](design.md#handoff-payload)。换源时先取得连续流，再确认首组处理成功。遇到损坏或超限的组时停止，不回调该组，不更新它的断点、结构或待决 XA。只读行流已返回的行不具备事务确认语义。

| 场景 | 输入和验收 |
|---|---|
| S260 换源前缀 | 初始失败次数 2。候选依次发模拟轮转、格式描述、PREVIOUS_GTIDS、心跳、真实轮转和下一文件头，随后断线。报告 INITIALIZE、次数 3。心跳时间更新，真实轮转和后续文件头各计一次，断点仍属旧源 |
| S261 首组中断 | A → B → C 依次 NEXT。B、C 都在同一新 GTID 的 BEGIN 后断开，阶段均为 SUBSCRIBE，次数连续增加。不能回到 A，旧断点不变。只收到前缀心跳时允许一直等待 |
| S262 换源完成 | 新组经正常处理、过滤为空、XA 准备或获准跳过缺失分支后均可重新选源，下一次断开次数为 1。首个 GTID 只计一次。批量 3 时首笔普通写入处理成功仍未落盘，按 S175 恢复。同源心跳沿用 S123 |
| S263 组头长度 | 普通、匿名及带标签组声明物理长度 N。实际 N 通过，N±1 拒绝。采集窗口、reset 历史段和完整消费结果一致。未声明长度的组仍检查外层载荷字段 |
| S264 压缩终态 | BEGIN → XID、BEGIN → COMMIT、BEGIN → ROLLBACK 通过。只有 BEGIN、COMMIT 后又有 BEGIN、提前 XID 或尾部残片均失败。采集窗口仍执行自身的 XA 和 DDL 限制 |
| S265 可选展开长度 | ZSTD 和原样载荷分别省略字段 3 或填入实际值，结果一致。非空载荷声明 0、少 1 或多 1 字节均失败。跨块、空尾块和帧尾截断不得提前交出终态 |
| S266 内部事件限额 | 单个事件含头 N 字节，限制 N 或 0 通过，N−1 抛 TransactionLimitException，报告 maxInnerEventBytes、文件、组起点、可用 GTID、阈值和 N。只收到超长事件头时即拒绝，不等待整个事件 |
| S267 多事件 | 同组多个事件分别未超限，累计超过限额仍可处理。订阅、跳转、采集和只读行流共用单事件限制。外层物理超限优先于解压，沿用 S249 |
| S268 数组差异 | 对 [1,2] 分别 INSERT 7 到 `$[last-5]` 和 `$[5]` 得 [7,1,2] 和 [1,2,7]。两处 REPLACE、REMOVE 及非法 `$[-1]` 均拒绝 |
| S269 复制变量 | 8.0.25 使用 log_slave_updates 和 master 前缀，8.0.26、8.4 使用 log_replica_updates 和 source 前缀。实际连接的 UUID、校验算法和心跳周期保持原有约束 |

<a id="ddl-default-cases"></a>

### DDL 默认值、消费入口和物理格式 · S270 至 S279

同一位置首次采集和逐条回放应得到一致的列序、可空性、排序规则及 EXTRA。独立调用 `SchemaRepository::apply()` 可按语句传入 `defaults: new DdlDefaults('utf8mb4_general_ci', false)`。省略时使用 utf8mb4_0900_ai_ci 和显式时间戳规则。订阅从各自的 QUERY 取值，结果随结构和位点一起确认。

| 场景 | 输入和验收 |
|---|---|
| S270 会话隔离 | 库为 utf8mb4_bin。两个连接交替以默认值 utf8mb4_general_ci、utf8mb4_0900_ai_ci 执行建表和字符集转换，显式 CHARSET=utf8mb4 时分别采用当前会话规则。省略字符集继承库，显式 COLLATE 优先，latin1 不受影响 |
| S271 列和转换 | 表为 utf8mb4_bin。直接添加 VARCHAR 继承 bin，显式 CHARACTER SET utf8mb4 采用会话规则。CONVERT TO CHARACTER SET utf8mb4 同步转换表和字符列。文本主键的正反向 WHERE 使用当时的 COLLATE |
| S272 时间戳 | 关闭 explicit_defaults_for_timestamp 后建表，首列 TIMESTAMP(3) 省略属性时不可空，EXTRA 含 DEFAULT_GENERATED 和 on update CURRENT_TIMESTAMP(3)。第二个 TIMESTAMP 不自动更新。首列显式 NULL、常量 DEFAULT 或仅指定 DEFAULT CURRENT_TIMESTAMP 时，第二列仍不提升。开启时普通 TIMESTAMP 默认可空 |
| S273 改表 | 分别用 ADD FIRST、CHANGE AFTER、MODIFY 重排或重定义 TIMESTAMP。按最终顺序判断首个时间戳。只移动其他列、删除前列或改变其他列时保留原列已解析属性，不因会话切换重算旧列 |
| S274 断点与 SQL | DDL 落盘后重开 SQLite，和独立采集对比。源端更新 n 并保持 ts 原值，正向和逆向 UPDATE 均应包含 ts = ts，实际执行后核对 n、ts 和命中行数 |
| S275 数字列名 | 列名为字符串 0、1。INSERT 和 DELETE 依序返回 ['0','1']，仅改变第二列的 UPDATE 及逆向事件返回 ['1']。严格比较类型，行数组保持 PHP 原生键 |
| S276 订阅入口 | 换源首组回调异常保留原断点，成功后才报告首组完成。停止、批量确认和缺失 XA 沿用 S260 至 S262 的判定 |
| S277 跳转入口 | 从 C 扫描 DDL、普通写入、XA PREPARE 至目标前 B，只更新工作库，不执行业务回调。成功发布 B，失败保留 C。缺失分支仍由 onMissingXa 决策 |
| S278 XID 事件体 | 去除事件头和校验尾后长度 8 通过，7、9、0 均拒绝。覆盖四种模式、CRC32 和原样载荷内部事件，不要求纯物理扫描解压载荷 |
| S279 QUERY 组尾 | SCHEMA 已解码的 BEGIN 不能在声明组尾或采集终点结束。BEGIN 后接合法 XID 通过，独立 DDL 仍按范围判断。GTID 定位只看物理组和长度，FULL 由组装器确认 |

<a id="boundary-cases"></a>

### 数据库默认值、事务边界和展开限制 · S280 至 S291

| 场景 | 输入和验收 |
|---|---|
| S280 重建库 | 写入端 collation_server 为 utf8mb4_general_ci，default_collation_for_utf8mb4 为 utf8mb4_0900_ai_ci。DROP DATABASE 后重建同名库，省略字符集。库、表、文本主键及 DELETE 的 COLLATE 均为 general_ci。逐条重开 SQLite 后与首次采集一致 |
| S281 默认值优先级 | 显式 COLLATE 优先，其次是指定字符集的默认值。仅省略两者的 CREATE DATABASE 继承写入会话的 serverCollation。未知编号仅在需要该值时停止，保留原断点。两版 MySQL 的 COLLATIONS 编号和名称与内置表逐项核对 |
| S282 普通组截断 | GTID → BEGIN → TABLE_MAP，可再跟 WRITE_ROWS。到声明终点、快照 P0 或扫描 P1 仍未结束时拒绝。活动事务后出现下一组头、STOP 或真实轮转也拒绝。心跳不结束事务 |
| S283 物理跨度 | 声明 128 字节，实际 128 通过，127 和 129 均拒绝。文件和 GTID 模式均在业务交付前停止，保留原断点。无声明长度的组按事件语义结束 |
| S284 载荷顺序 | 缺少 BEGIN 的 TABLE_MAP、ROWS_QUERY、行事件在解码行之前失败。BEGIN → XA COMMIT、XA END 后继续写行、提前 XID 和最后仍处于活动状态均拒绝。SCHEMA 和 FULL 对已展开载荷执行相同顺序检查 |
| S285 正常终态 | 单条 DDL、BEGIN 内建表并写行、保存点、普通回滚、XA 准备、单阶段提交、直接回滚和独立结束段均按原有规则交付。XA PREPARE 闭合当前物理组，后续普通事务可以继续 |
| S286 读取入口 | 订阅和跳转共用边界判定，rows() 在返回行前拒绝已知错误，调用方提前结束迭代不强制读尾。独立字段解码仍接受 TABLE_MAP 加行事件片段。纯 GTID 定位不解压、不解析 DDL |
| S287 结构窗口 | 正常 BEGIN → 行事件 → XID 通过，P0 不得切开事务。历史段允许已识别且不影响订阅库的组，采集窗口仍拒绝 DDL、XA 和未知事件。VIEW_CHANGE 保留 S186 至 S191 的独立限制 |
| S288 累计上限 | 载荷展开 N 字节，每个内部事件均小于 N。上限 0、N 通过，N−1 报 maxUncompressedTransactionBytes。错误包含文件、组起点、GTID、限制和观测值 |
| S289 声明与实际 | 有声明时解压前拒绝超限。省略声明时逐块累加，跨块及末块都计入，下一载荷从零开始。伪造较小声明仍校验真实长度 |
| S290 过滤与恢复 | 被过滤表和外库产生的物理展开字节也计入。超限组不交付、不重连、不落盘，放宽后从原断点重读。已返回的只读行不具备事务确认语义 |
| S291 资源配置 | 单事件限制、累计展开限制、物理事务字节和业务事件数分别生效。保持扁平 Config，普通订阅仍按批次与时间确认，跳转沿用工作库语义 |

<a id="contract-cases"></a>

### 排序规则名称、异常分类和消费确认 · S292 至 S301

| 场景 | 输入和验收 |
|---|---|
| S292 名称来源 | 分别以显式 COLLATE、DdlDefaults 的 UTF8MB4_GENERAL_CI 和编号 45 建库建表，库、表和文本列均为 utf8mb4_general_ci，结构快照一致 |
| S293 别名与继承 | serverCollation 为 UTF8_GENERAL_CI 时省略建库选项，库表和字段继承 utf8mb3_general_ci。重载快照后转换到 utf8mb4，字符宽度和列定义与规范名称输入一致。未选中的未知编号仍按 S281 处理 |
| S294 物理跨度 | 对普通组和载荷组分别声明实际长度 N、N−1、N+1。N 成功，其余抛 CheckpointException，reason 为 HISTORY_MISMATCH。载荷组在解压前核对外层跨度。无声明的普通组仍可按语义闭合 |
| S295 事务顺序 | 缺少 BEGIN 的 XID、重复 BEGIN、XA END 标识不匹配均抛 BinlogException。普通和载荷内的同类错误保持相同类型。结构扫描在 P0 前验证 XA 顺序，保留文件、位置和原始原因。采集窗口内的 XA 按 S296 处理 |
| S296 快照窗口 | 合法 BEGIN → 行 → XID 被 P0 或扫描终点切开，或采集期间发生 DDL、XA 时抛 BootstrapException。若组头声明 BEGIN 即为组尾，则是 HISTORY_MISMATCH。纯定位仍按 S279 检查物理边界 |
| S297 载荷损坏 | 外层跨度正确但内部事件截断或载荷体长度错误时抛 BinlogException。超过内部事件或累计展开限额仍抛 TransactionLimitException |
| S298 入口一致性 | 对订阅、跳转的演进区间、完整 rows() 和结构扫描复用 S294、S295、S297。出错组不交付、不确认，不触发网络重连。只读行可能在发现组尾错误前已经返回。独立字段片段沿用 S286 |
| S299 配置装配 | 批量 3、间隔 200 毫秒时订阅请求的心跳上限为 0.2 秒，仍受读超时一半约束。重连保持配置，断点计数从已持久化位置重新开始。消费和 XA 恢复使用相同的缓存阈值及目录。跳转不缓存普通行，需要保存 XA 准备段时沿用相同配置 |
| S300 同步确认 | 批量 3，依次交付 T1、T2、T3，间隔未到期且无其他强制确认。每次回调只收到一笔，回调内均读到 P0。第三次正常返回后只写一次 P3。若 T3 抛异常则保留 P0，重启重放三笔 |
| S301 提前合并 | 批量 100，T1 返回后遇到订阅库 DDL，DDL 回调正常返回即合并落盘至 P2。只有 T1 后进入空闲时，由到期后的心跳确认 P1。两种路径均无额外业务回调，调用方不能依赖攒满 100 笔再写下游 |

<a id="member-cases"></a>

### S302 至 S309　字段保真、结构一致性与 SQL 生成

[实现设计](design.md#member-and-layout)。格式见[缓存契约](#buffers)。三批按下列顺序验收。

| 场景 | 输入与预期 |
|---|---|
| S302 成员原值 | id=7，s 为 `SET('','x')`，e 为 `ENUM('','x')`，n 从 10 变为 11。s 掩码 0 → 1，两侧均展示空串，变更列仍含 s 和 n，正向参数为 ['1',11,7]，逆向为 ['0',10,7]。单独改变 s 也生成 UPDATE。e 序号 0 → 1 可区分，写入 1 成功，写回错误值 0 报 UNSUPPORTED_VALUE。 |
| S303 镜像与缓存 | SET 全 64 位绑定 '18446744073709551615'。NULL、缺列、掩码 0 分开。定位用 before，写入用 after。普通行、局部 JSON 更新、1 字节文件缓存、XA PREPARE 后重开再提交应保持相同语义，逆向交换两侧原值，旧载荷拒绝恢复。 |
| S304 字符列 | VARCHAR(8) 排序规则编号 8 对应 latin1_swedish_ci，历史定义为 ascii、VARBINARY 或其他排序规则时拒绝。分别验证列清单和默认值加例外两种编码，包含 TEXT、BLOB 及 FULL 中独立编号的 ENUM、SET。未提供排序规则时仍按历史结构解释。若给出逐列清单，则列数必须匹配对应类别，默认值的例外序号不得越界。 |
| S305 物理宽度 | 精确可计算的 CHAR、BINARY、VARCHAR、VARBINARY 核对最大字节数，区分多字节字符与字节，TEXT、BLOB 核对长度前缀。矛盾时在 TABLE_MAP 停止，无后续交付或确认。 |
| S306 结构回滚 | S34 的异常流在 rows、订阅和跳转均于 ROLLBACK 停止。用 RENAME COLUMN a TO b 后回滚再写 42，不能交出 b=42。普通回滚仍按原契约处理，上一组已提交的 DDL 不影响下一组。 |
| S307 SQL 定位 | 同一 Table 依次以完整主键、缺少主键但含完整唯一键、显式指定该唯一键、再次默认调用生成 DELETE。依次用主键、报 NO_LOCATOR、用指定列、报 NO_LOCATOR。ALTER 后按新结构定位，旧事件不受影响。 |
| S308 宽表 | 8、128、512 列，首列为主键。各生成 5,000 条 DELETE，核对模板和参数。结构只按需分析一次，最后引用释放后可回收。记录耗时，不规定机器相关阈值。 |
| S309 隐式与显式同名 | 两种来源的普通索引都不进入快照。连续 DDL 和重开 SQLite 对照 [S343](#schema-contract-cases)，只核对行映射、主键及 SQL 行为。 |

<a id="index-probe-cases"></a>

### S310 至 S327　取消临时表探测验收

保留编号供追溯。S310 至 S316 的探测开关和分批、S317 至 S321 的压缩副本与权限、S322 至 S327 的索引来源和刷新拦截均退出验收。新场景见 [S107、S108](#recovery-cost) 和 [S343 至 S350](#schema-contract-cases)。第 4 节保留当时的实测记录。

<a id="probe-privileges"></a>
<a id="index-lifecycle"></a>

### S328 至 S329　账号分离和断点续读

表过滤不缩小采集范围。以下按目标版本列出权限，所有引擎和压缩表使用相同的字典读取路径。

| 使用场景 | 权限与范围 | 用途 |
|---|---|---|
| 仅用 RESUME 续读 | 全局 `REPLICATION CLIENT` 和 `REPLICATION SLAVE` | 复用已有断点，读取位置和复制流，无需业务库 SELECT。复制流可包含其他库的数据，表过滤不限制账号读取 binlog 的范围 |
| 采集并订阅 | 订阅库 `SELECT`，全局 `REPLICATION CLIENT` 和 `REPLICATION SLAVE` | 采集字典、查看日志文件和位点、读取复制流。GTID、主备切换和 XA 无需 BACKUP_ADMIN 或 XA_RECOVER_ADMIN |

采集不需要 `CREATE TEMPORARY TABLES`、`SESSION_VARIABLES_ADMIN`、业务表 DDL 或写权限。不为采集切换 `innodb_strict_mode` 或 `sql_require_primary_key`。

| 场景 | 输入与预期 |
|---|---|
| S328 独立账号 | 用采集账号建点。仅有两项复制权限的账号以 RESUME 打开同一 SQLite，消费压缩表的加索引、外键 DDL 和 INSERT。文件和 GTID 模式下都交付原文，列序、值和主键与源表一致，无字典回查。 |
| S329 缺失与重连 | 无断点的 RESUME 报 NOT_FOUND，不采集、不建点。已有断点时中断复制连接，返回 RETRY 后复用已确认结构和位点，后续事务正常交付，消费账号无需采集权限。 |

**独立进程示例**　两份 Config 使用同一订阅库、SQLite 路径、GTID 模式和对应源。消费进程独立配置有效的 serverId。两个进程先后运行，不能同时持有订阅锁。

```php
// 采集进程，首次建点后退出。已有断点时 initialize() 只做恢复。
(new MysqlCdc($initialConfig))->initialize();
```

```php
// 消费进程，只配置复制账号。断点缺失时停止。
(new MysqlCdc($readerConfig))
    ->setOnTransaction($callback)
    ->subscribe(StartupMode::RESUME);
```

<a id="key-parts"></a>

### S330 至 S342　精确定位、主键成员与生成的不可见主键

与[历史结构和定位契约](#schema-contract)配套。未指定定位列时仅使用真实主键。保留 SET 精度、主键定义和 GIPK 相关断言。

**第一批　SET 定位。** 按历史定义的成员数选择模板，赋值仍绑定无符号十进制掩码。分别用预处理和纯文本执行 UPDATE、DELETE 及逆向事件，比较完整行集。只核对受影响行数不足以发现误改。

| 场景 | 输入与验收 |
|---|---|
| S330 53 个成员 | 相邻掩码 9007199254740990 和 9007199254740991 只命中后者，列侧不加 CAST。 |
| S331 54 个成员 | 显式指定 SET 列定位，唯一键掩码 9007199254740992 和 9007199254740993 只命中后者。即使不可见唯一索引未被优化器采用，前一行保持原值。 |
| S332 64 个成员 | 主键掩码 9223372036854775809 和 18446744073709551615 均可定位，保留相邻行。预处理与纯文本写回同值的 BIT(64)、BIGINT UNSIGNED 和 SET 均不截断、不报 1292。 |
| S333 联合键 | (tenant, flags) 中相同掩码分属两个租户，只修改目标租户。逆向使用新键值。SET 定位双侧转换时参数顺序和占位符偏移仍正确。 |

**第二批　主键成员。** S334、S335、S337、S339 的二级索引覆盖、外键索引命名及探测断言不再适用。级联保护仍按原有外键场景验收。

| 场景 | 输入与验收 |
|---|---|
| S336 成员变化 | 主键 `(a,b(5) DESC,c)`，b 为 VARCHAR(32)。删除 a、改名 b 为 code 后，主键为 `(code(5) DESC,c)`。默认定位报 NO_LOCATOR，不能当成完整列。 |
| S338 结构恢复 | 对照字典采集、DDL 演进、文件缓存及 SQLite 重开后的 XA 终态，主键成员顺序、前缀和方向一致。 |

**第三批　生成的不可见主键（GIPK）。** 在 MySQL 8.0.30 及以上的隔离测试实例中，写入会话开启自动生成，测试将全局 show_gipk_in_create_table_and_information_schema 设为 OFF。测试结束恢复原设置。

| 场景 | 输入与验收 |
|---|---|
| S340 字典隐藏 | 初始化读到第一列 my_row_id、AUTO_INCREMENT、INVISIBLE 及 PRIMARY，业务列从 2 开始。服务端全局可见性保持关闭。 |
| S341 批量采集 | 至少 32 张 GIPK 表只用一条字典查询连接。各表均读到 my_row_id 和 PRIMARY，无逐表查询。 |
| S342 刷新恢复 | reset、syncSchema 及 RESUME 后字段顺序一致，刷新不推进位点。INSERT 按实际列映射，UPDATE 可用 my_row_id 定位。 |

<a id="schema-contract-cases"></a>

### S343 至 S350　历史主键与显式定位列

在 MySQL 8.0、8.4 分别对照字典采集、连续消费和 SQLite 重开结果。涉及 SQL 的正例对照预处理和纯文本执行后的目标行与未触及行。反例验证生成阶段的异常，不能执行任何误定位语句。

#### S343　同名索引不能证明业务列唯一

关闭自动生成不可见主键，准备两张无主键表，列为 `a INT NOT NULL, b INT NOT NULL, n INT`。第一张用 `CONSTRAINT a FOREIGN KEY (a) REFERENCES parent(id)` 生成支持索引 a，随后执行 `DROP FOREIGN KEY a`，保留该索引。第二张显式声明 `KEY a(a)`。此时建点。分别在两个表上执行以下语句，将 t 换为实际表名。

```sql
ALTER TABLE t ADD UNIQUE KEY (a,b);
ALTER TABLE t DROP INDEX a;
```

用独立测试连接核对源表。第一组原索引被覆盖，新增的唯一键名为 a，删除后无键。第二组保留显式索引 a，新增唯一键名为 a_2，删除 a 后仍有 a_2。两组都应交付两条 DDL，确认后均无真实主键。在已无唯一约束的一组写入 `(7,8,10)` 和 `(7,8,20)`，再执行 `UPDATE t SET n=11 WHERE n=10`。预期 UPDATE 交付一条行事件，n 从 10 到 11，a、b 分别为 7、8。默认 `toSql()` 报 `NO_LOCATOR`，不得生成会同时匹配两行的条件。在仍有唯一键的一组插入再删除 `(7,8,10)`，默认定位同样失败。调用方确认目标表唯一性后可显式指定 `['a','b']`。

| 场景 | 输入 | 预期 |
|---|---|---|
| S344 业务键更新 | id=100 为主键，tenant=7。单号从 A001 改到 B001，另有租户 8 使用相同旧单号。对同一事件依次默认、指定 `['tenant','order_no']`、再次默认 | 默认两次都只用 id=100。显式条件按 tenant、order_no 排列，正向定位 (7,A001)，逆向重新指定后定位 (7,B001)。租户 8 不变 |
| S345 不可定位 | 有可用主键时分别指定空列表、不存在的历史列、生成列、before 缺失的列、值为 NULL 的列。UPDATE 另测仅 after 有值 | UPDATE 和 DELETE 均报 NO_LOCATOR，不改用主键。无主键 INSERT 仍可生成，逆向 DELETE 需要单独提供可用定位列 |
| S346 混合改表 | `t(id,a,b)` 原主键 id。同一 ALTER 添加普通索引和唯一索引，重排 b 到首列，删除主键并增加 `PRIMARY KEY(a,b)` | 只交付一条原始 DDL。确认后列序 b,id,a，主键顺序 a,b。改表前保留的事件仍按 id 定位，重开后新事件按 a,b 定位 |
| S347 纯索引与刷新 | 对有主键的表 ADD、RENAME、DROP 二级索引。每次先让回调抛异常再重试。追平后在结构适用的前提下 `syncSchema()` | 失败不确认，重试原文和操作对象一致，确认后位点前进，字段和主键不变。刷新不受隐式来源影响，不动位点、GTID 集合和待决 XA |
| S348 权限和引擎 | 按 S328 采集 MEMORY 显式 BTREE、MyISAM、InnoDB 压缩表、通用表空间表及开启 `sql_require_primary_key` 前已存在的无主键表。初始化、重置和刷新分别测试 | 逐表 SHOW CREATE、临时表 SQL、索引探测及字典辅助连接均为零。可见列、真实主键和引擎正确。开启级联检查后仍拒绝 CASCADE、SET NULL |
| S349 历史结构 | XA 在主键 id 下准备，重启后交付终态，再消费换键 DDL。另以 1 字节缓存阈值保留换键前后的普通事务 | XA 和旧文件事件按 id 定位，新事件使用新键。快照及载荷无二级索引或调用方指定的定位列。旧版不兼容格式拒绝读取，不自动重建 |
| S350 字典与回放 | 仅有非空 UNIQUE 的表、真实联合主键表、GIPK 表分别做初采、改列、LIKE、重开和重新采集 | 按源端真实 PRIMARY 核对每张表。仅有 UNIQUE 时即使 COLUMN_KEY 显示 PRI 也返回 `[]`。字段名、列序、主键成员及默认定位行为在各路径一致 |

<a id="final-boundaries"></a>

### S351 至 S358　空间值回放、断点位置和物理边界

第一批覆盖 S351 至 S354。空间字段面向内部格式兼容、空间参考系定义一致的 MySQL。回放结果对照源列 `HEX(g)`，不能只检查 SQL 执行成功。第二批覆盖 S355 至 S358。物理位置使用字节偏移，最大值为 4,294,967,295。超限输入不需要构造数 GiB 的真实载荷，可用靠近上限的起点和真实长度的短事件验证。

| 编号 | 输入与操作 | 预期 |
|---|---|---|
| S351 空间往返 | SRID 0、4326、3857，含 POINT、LINESTRING、空集合及 NULL。带空间索引的 POINT SRID 4326 从经度 121.47、纬度 31.23 更新到 80、30。依次回放 INSERT、UPDATE、DELETE，再逆序回放反向事件 | 预处理和纯文本每一步的完整字节均等于对应源镜像。80、30 不得变成 30、80。反向恢复旧值，最后恢复空表 |
| S352 约束 | 以空间列显式定位。另将 SRID 0 的点及 4326 的线分别写入 POINT SRID 4326 列 | 定位报 `UNSUPPORTED_VALUE`。写入由目标 MySQL 拒绝，不改写 SRID、几何类型或坐标 |
| S353 轻量读取 | 未建点、已清空、已建点含大量表、GTID 模式分别调用。另在副本中破坏表结构记录 | 无断点返回 null，不创建文件。两种模式均返回 UUID、文件及偏移，越界偏移报 `INVALID_POSITION`。不加载表定义、XA 或集合。损坏表定义不影响位置查询，完整读取仍须报错。存储失败不能报成无断点 |
| S354 确认与换源 | 另一实例读取。SQLite 在 A/f1:500，内存已处理到 800，刷新后再读。随后换源至 B/f2:120 | 依次得到 A/f1:500、A/f1:800、B/f2:120。UUID、文件、位置来自同一已提交行，不取内存值，不阻塞订阅锁 |
| S355 请求范围 | 文件模式从 4、0xffffffff 发起请求，另以 3、0x100000000 建点或指定 seek 目标 | 两个合法起点按无符号小端编码。非法位置在发出复制请求前报 `INVALID_POSITION`，不截断、不改断点 |
| S356 已知物理跨度 | GTID 组头声明长度，起点加长度分别等于上限、超过上限 1 字节 | 前者可继续核对组尾。后者在物理扫描上界足够时仍按 `HISTORY_MISMATCH` 在组头拒绝，不交付本组，不发布进度。定位扫描与消费均受约束 |
| S357 连续性 | 无组长度时从接近上限处收到位置回绕的物理事件。另测正常 ROTATE 到下一文件位置 4 | 回绕按历史不连续停止，保留最后有效断点。正常轮转仍按新文件头规则确认，不比较不同文件的绝对偏移 |
| S358 支持边界 | 文件清单中的文件大小超过上限，目标组仍完全在可表示区间。另有提交时间先后为 10:00:01、09:59:58 的两个事务 | 文件大小本身不阻止读取合法前缀。按日志顺序交付两组，不按时间重排或跳转。调用者过滤后正常返回仍视为处理成功 |

<a id="evolution-cases"></a>

### S359 至 S369　结构演进与订阅边界

对照[职责与处理顺序](design.md#evolution)。每次失败均核对没有交付失败组、没有补写待确认进度，重新打开正式库后结构、位置及待决 XA 仍一致。重复投递已成功返回但未提交的前序事务符合原有语义。

| 场景 | 输入及操作 | 验收结果 |
|---|---|---|
| S359 字段容量 | 无常量默认值的单列 latin1 VARCHAR(16383)、VARCHAR(16384) 分表执行 CONVERT TO CHARACTER SET utf8mb4，非严格模式。另测超长列的 CREATE、ADD、MODIFY、CHANGE 和二进制列 | 对成功记录的 DDL，前者仍为 VARCHAR，后者为 MEDIUMTEXT。以源端字典核对实际类型、字符集和长度，重开后第一行仍能映射。只改表默认字符集不改旧列。严格模式下源端拒绝的语句不构造事件 |
| S360 级联约束 | 开启检查。已存在子表时执行带 ON DELETE CASCADE 的 CREATE TABLE IF NOT EXISTS，再对新表和混合 ALTER 实际新增约束 | 已存在时交付原 DDL，确认后结构不变。真正新增 CASCADE 或 SET NULL 时整条在回调前拒绝，含先加列再加外键的情况 |
| S361 查询待决 XA | 读者看到待决表后，另一连接清空断点，再读取摘要 | 单次调用返回清空前的完整列表或清空后的空列表，不出现表不存在异常。无文件时不创建。独立调用各有读快照 |
| S362 接收计量 | 起始模拟轮转、起始格式描述、真实轮转、新文件真实格式描述、心跳依次到达 | 仅两条真实物理事件累计数量、原始字节和最近接收时间。心跳只更新心跳时间。换源前缀不得二次计量 |
| S363 停止与断线 | 未确认批次存在，读包时请求停止且收到明确断线。分别注册和不注册断线回调 | 两种均正常退出，决策次数和额外写入为零。未停止且无决策时重抛原异常。停止不能吞掉业务、存储、解码及决策回调异常 |
| S364 只更新进度的 DDL | 依次增删改名二级索引、TRUNCATE、已存在的可选建表。先抛异常再重试 | 保留原文、操作和变化两端。复用原 Table，失败不确认，重试成功立即确认此前批次和本组。禁止写 cdc_schema 和更新 schema_json 仍能完成 |
| S365 结构写入 | 混合 ADD INDEX 和 ADD COLUMN、删换 PRIMARY、改名、LIKE、修改默认排序规则、删除空库 | 新列和主键正确，改名不遗留旧表。共享 Table 也需保存新名字。零张表时库默认值及删除状态仍可发布、重开 |
| S366 跳转工作库 | 从 C 越过纯索引 DDL 到目标组前。另在前缀中再添加一条改列语句 | 前者无业务回调，不创建工作库结构表，正式库不重写结构。后者首次改列才复制，成功发布新列，目标校验失败保留原状态 |
| S367 换源进展 | 候选节点进入复制阶段、首个完整空组处理成功、首次批量落盘依次到达 | 分别只切换运行阶段、重置失败次数及访问记录、发布候选源位置。首组前中断仍累计故障。沿用 S260 至 S262 |
| S368 视图组 | 按 S186 至 S189 的正常、重复、夹杂、截断样本分别送入完整消费流和采集窗口 | 心跳不参与组边界。完整独立组按空组处理，异常组拒绝确认。采集窗口保留原白名单和错误类别。原始事件、片段解码及纯定位不增加该检查 |
| S369 组头限额 | 普通、匿名、标签及压缩组声明 N 字节，上限 N 或 N−1。缺失声明时逐事件读取 | N 正常检查组尾。N−1 在读取下一事件前报声明超限，actual=N。声明越过物理位置上界仍按 S356 拒绝。无声明按已读量拒绝。未提前超限时保留 S294。只检查跳转前缀，不对目标组施加组装限额 |

<a id="baseline"></a>

## 4. 验证记录

> 各轮记录对应当时的代码版本和验收规则。临时表探测、二级索引维护、逐表并发采集和自动唯一键定位的旧结果仅供追溯。新规则的验证状态见[进度表](#verification)。

<a id="evolution-results"></a>

### 结构演进与订阅边界 · S359 至 S369

基于 `e16720f` 的工作区。PHP 8.5.11、PHPUnit 10.5.67、zstd 0.19.1。两版各用一对隔离的 Docker GTID 主备执行 unit、integration、compatibility，含受限订阅账号、gh-ost 和 pt-online-schema-change。恢复和三节点单主组复制另建独立容器。下表各项均通过，无跳过。

| 环境与套件 | 测试数 | 断言数 |
|---|---:|---:|
| MySQL 8.0.46 全量 | 4,911 | 69,835 |
| MySQL 8.4.13 全量 | 4,911 | 69,838 |
| [Docker 恢复](tests/Docker/RecoveryTest.php) 两版合计 | 4 | 206 |
| [三节点组复制](tests/Docker/GroupReplicationTest.php) 两版合计 | 2 | 34 |

- S359、S360。[字符集转换](tests/Integration/SchemaDecoderTest.php)在非严格模式下逐表确认 DDL，重开后读回 16,383 和 16,384 个四字节字符。断点类型分别为 varchar(16383) 和 mediumtext。[真实历史](tests/Integration/HistoryTest.php)验证已存在子表的可选建表仍交付，下一行保持旧列。实际新增约束的拒绝见[级联单测](tests/Unit/RollbackTest.php)。
- S361 至 S363。[两个 SQLite 连接](tests/Unit/CheckpointStoreTest.php)在检查存在性后插入 clear，旧快照仍能读取原分支，新查询为空。[订阅重试](tests/Unit/SubscriptionRetryTest.php)以构造流精确交错停止和读包异常，核对真实文件头与心跳的计量。Docker 恢复测试另覆盖断开、重连、重启和待决 XA。
- S364 至 S366。[合并确认](tests/Unit/CheckpointBatchTest.php)和[跳转](tests/Unit/SeekTest.php)用 SQLite 触发器禁止结构写入，并检查工作库是否创建结构表。真实订阅 ADD INDEX、跳转跨越 RENAME INDEX 后，DROP INDEX 和 ADD COLUMN FIRST 的混合语句正常演进，重启首行为 amount=12、id=1、n=9。未执行大规模吞吐测量。
- S367、S368。[换源](tests/Unit/GtidRecoveryTest.php)分别核对失败次数、已处理位置和落盘位置。[视图组](tests/Unit/ViewChangeTest.php)覆盖重复、夹杂、截断和心跳。三节点集群采集期间成员重加入，8.0.46 实际收到 1 个 VIEW_CHANGE，8.4.13 收到 0 个。两版均检查行交付、GTID、确认位置和并发 DDL 拒绝。
- S369。[载荷测试](tests/Unit/TransactionPayloadTest.php)用取下一事件即失败的迭代器验证普通、匿名、标签组头提前拒绝。双版本实际跳到含 8,192 字节文本的目标组之前，1,024 字节限额在正式订阅时按声明拒绝。调整至声明长度后完整交付，报告的物理跨度与声明一致。

<a id="position-results"></a>

### 空间回放、轻量读取和物理边界

基于 `1ac304b` 的工作区，PHP 8.5.11、PHPUnit 10.5.67、zstd 0.19.1。每个版本使用一对独立的 Docker GTID 主备。运行 `unit,integration,compatibility`，含真实 gh-ost 与 pt-online-schema-change。两个版本都未跳过用例。

| MySQL | 测试数 | 断言数 | 结果 |
|---|---:|---:|---|
| 8.0.46 | 4,876 | 69,497 | 通过 |
| 8.4.13 | 4,876 | 69,500 | 通过 |

- S351、S352。[回放测试](tests/Integration/SubscribeTest.php)设置 1 字节事务缓存阈值，实际接收三笔事务，分别按预处理和纯文本正反向执行，每步比较空间列完整字节。目标列拒绝错误 SRID 和错误几何类型，错误码分别为 3643 和 1416。[SQL 单测](tests/Unit/SqlTest.php)验证显式空间定位被拒绝。
- S353、S354。[SQLite](tests/Unit/CheckpointStoreTest.php)对照未提交写入、清空、损坏结构与存储错误。[批量确认](tests/Integration/SubscribeTest.php)中子进程停在第五笔回调，父进程读到第三笔，强杀后仅重放第四、五笔。[换源](tests/Integration/GtidFailoverTest.php)中首笔回调仍见旧源，提交后新源位置与完整断点一致。
- S355 至 S358。[源位置](tests/Integration/HistoryTest.php)通过真实 MySQL 连接查询模拟状态列。另用 [GTID 组长](tests/Unit/GtidRecoveryTest.php)、[文件请求与扫描](tests/Unit/BinlogScannerTest.php)、[事件连续性](tests/Unit/ContinuityTest.php)及[时间倒序](tests/Unit/TransactionMetadataTest.php)离线验证。没有写出超过 4 GiB 的实际 binlog，也未执行第 5 节的规模和故障矩阵。

**本机读取采样**　复用 [GtidRecoveryTest](tests/Unit/GtidRecoveryTest.php) 的单列 INT 定义，按文件模式建临时 SQLite 断点。每档各调用 13 次，交替顺序，完整读取后提取 BinlogPosition，与轻量结果逐次核对。下表为中位数。未模拟并发写入和复杂表结构，不作为性能承诺。

| 表数 | `getCheckpoint()` 后提取位置 | `getCheckpointPosition()` |
|---:|---:|---:|
| 1 | 0.077 ms | 0.063 ms |
| 100 | 0.500 ms | 0.071 ms |
| 1,000 | 4.749 ms | 0.153 ms |
| 5,000 | 29.106 ms | 0.223 ms |

<a id="primary-results"></a>

### v11 历史主键、批量采集及显式定位

以 `acc59ad` 为基线的本轮工作区。使用 PHP 8.5.11、Swoole 6.2.2、PHPUnit 10.5.67 和 zstd 0.19.1。Docker 中按版本各建一对 GTID 主备，确认没有副本独立初始化产生的额外 GTID 后运行。以下仅记录实际覆盖的范围。

| Docker MySQL | PHPUnit 用例 | 断言 | 结果 |
|---|---:|---:|---|
| 8.0.46 | 4,859 | 69,403 | 全部通过，无跳过 |
| 8.4.13 | 4,859 | 69,406 | 全部通过，无跳过 |

每版运行 `unit,integration,compatibility` 三个套件，包含相同的 3,145 项单元测试、1,703 项集成测试及 11 项兼容性测试。在线改表实际使用 gh-ost 1.1.11、pt-online-schema-change 3.7.2。第一次搭建时，两台副本分别多出 5 个本地初始化 GTID，空闲换源前置断言失败。重新从相同复制历史建主备后按原断言通过。V05 采样单独计数。

- [字段与主键](tests/Integration/SchemaMysqlTest.php)逐步对照 MySQL 字典。两个版本各独立运行 1,524 项，47,179 次断言通过。保留全部 Canal 和 Maxwell 输入，离线测试从既有样本提取列、主键和表属性。1 条重复二级索引名及 2 条引用不存在的二级索引列的样本改验结构，不再断言由解析器判断 SQL 合法性。按原统计口径 4,507 个上游步骤中应用 4,403 个，预期拒绝 104 个。
- [初始化与恢复](tests/Integration/BootstrapTest.php)对照自动和显式同名索引，核对 S343 的真实键名、DDL 原文、行镜像及默认拒绝。另测 GIPK 隐藏、联合主键、只有唯一键的表、复制账号重连及低权限采集。测试连接为核对结果使用的 SHOW INDEX 和 SHOW CREATE 不计入组件采集。
- S348 另用独立脚本先创建无主键的非空唯一键表、通用表空间表和压缩表，再打开全局 `sql_require_primary_key`。仅授予订阅库 SELECT 和两项复制权限的新连接确认设置生效。两版初始化、重置、刷新、重开均得到预期列和空主键。测试后恢复设置并清理表空间。
- [定位单测](tests/Unit/SqlTest.php)验证同一事件切换定位列、显式优先、缺列和 NULL 拒绝、前缀主键及逆向新值。[双版本 SQL 回放](tests/Integration/SubscribeTest.php)以不同租户同一业务键为对照，覆盖六种文本排序规则及高位 SET 的预处理和纯文本执行。[DDL 重试](tests/Unit/DdlDeliveryTest.php)验证纯二级索引变更仍交付并确认。[XA 恢复](tests/Integration/XaTest.php)验证混合 ALTER 后旧事务文件的逆向定位仍用 id，新事件按 a、b 定位。
- 断点 v10 和 XA v6 的拒绝分别见 [CheckpointStoreTest](tests/Unit/CheckpointStoreTest.php) 和 [XaTest](tests/Unit/XaTest.php)。没有测试旧格式迁移。

**V05 字典读取采样**　[SnapshotTest](tests/Workload/SnapshotTest.php) 每表两个 INT 列、一个主键和一个普通索引。两版各 1 项、6,109 次断言通过。每档仅计一次字典读取，耗时为单次样本，不作为性能阈值。

| MySQL | 100 张表 | 1,000 张表 | 5,000 张表 | 每档字典查询数 |
|---|---:|---:|---:|---:|
| 8.0.46 | 8.0 ms | 40.6 ms | 157.4 ms | 3 |
| 8.4.13 | 8.6 ms | 29.7 ms | 448.6 ms | 3 |

计时不含建表、清理、连接建立、日志核验及 SQLite 发布。首次清理 5,000 张表超过驱动默认 15 秒，单独延长测试 DROP DATABASE 的超时后复跑通过。未执行 V05 的持续写入及窗口内 DDL、轮转注入。

<a id="key-part-results"></a>

### v10 定位、索引成员和 GIPK 验证

[S330 至 S342](#key-parts)。PHP 8.5.11、PHPUnit 10.5.67。每个版本使用独立 Docker 主从实例。加载 zstd 0.19.1 运行 unit、integration、compatibility 三个套件，均无失败或跳过。

| MySQL | binlog_row_metadata | 测试 | 断言 |
|---|---|---:|---:|
| 8.0.46 | MINIMAL | 4,898 | 69,757 |
| 8.4.13 | FULL | 4,898 | 69,760 |

- 不加载 zstd 单独运行 unit，3,175 个测试、18,869 个断言通过。
- 实际执行预处理及纯文本 SQL，对照完整行集。原先 64 位掩码的逆向 INSERT 触发 1292，参数先转 DECIMAL(20,0) 后，两种路径均能恢复原值。
- DDL 与字典逐步对照，含降序索引、外键命名、删除前导成员和函数索引。XA 使用 1 字节缓冲阈值，重开后确认从文件读取的历史索引仍保留降序和前缀。
- 两版均以 32 张表验证隐藏 GIPK 的并行采集、刷新和恢复。另用仅有订阅库 SELECT 及两项复制权限的账号关闭探测后初始化，能读取 my_row_id 与 PRIMARY，服务端全局可见性仍为 OFF。测试恢复了原设置。未实测 8.0.30 以前的版本。
- 本地内存对照使用 10,000 张合成表，每表 6 个 INT 列、1 个单列主键和 4 个双列普通索引。每表独立解码 JSON，保留输入快照和 SchemaRepository，以加载前后 `memory_get_usage()` 差值计。基线 228920e 为 166.22 MiB，本轮为 186.76 MiB，增加 20.54 MiB。该值仅描述此结构样本，不含业务事件和 SQLite 缓存。

<a id="index-lifecycle-results"></a>

### 索引演进与分权验证

基于 ef20397 的工作区，PHP 8.5.11、PHPUnit 10.5.67。未加载 ext-zstd 时通过 3,165 项单元测试、18,816 个断言。加载 ext-zstd 0.19.1 后在两套独立的 Docker GTID 主备执行单元、集成及兼容性套件，包含 gh-ost 和 pt-online-schema-change，均无跳过。

| MySQL | binlog_row_metadata | 测试数 | 断言 | 结果 |
|---|---|---:|---:|---|
| 8.0.46 | MINIMAL | 4,879 | 68,999 | 通过 |
| 8.4.13 | FULL | 4,879 | 69,002 | 通过 |

- S322、S323。[IndexResolverTest](https://github.com/easy-swoole/mysql-cdc/blob/acc59ad97cba81546e8d50d838eef233ceed854d/tests/Unit/Schema/IndexResolverTest.php) 和 [BootstrapTest](tests/Integration/BootstrapTest.php) 对比改名、同名、只改大小写及同条 ALTER 两种子句顺序。重开 SQLite 后对照 SHOW INDEX，并执行 DROP KEY 验证被改名的键仍可删除。
- S324 至 S327。两版都验证了同名重建前后 SHOW CREATE 相同，重新探测后索引来源改变。原表更名和无关表候选均按全库规则处理。[XaTest](tests/Integration/XaTest.php) 验证拒绝刷新后断点与待决 XA 保持不变，恢复后可以复用已淘汰的索引名并交付原 XA。
- S328、S329。独立消费账号仅授两项复制权限。文件和 GTID 模式下分别中断此账号的复制连接，重连后交付列名 parent_id 和 b，值为 1 和 9。已有压缩表及新建压缩表均只保留 ab。外键列重命名与新增覆盖键分别执行，两版源库在本用例中均拒绝合并为单条 ALTER。
- 另运行 [RecoveryTest::testLiveReconnect](tests/Docker/RecoveryTest.php)，两版共 2 项、154 个断言通过，覆盖中断、批量位点重放、断线期间改列名和带待决 XA 的实例重启。

<a id="compressed-probe-results"></a>

### 压缩表探测与最小权限验证

基于 5101fa3 的工作区，使用 PHP 8.5.11、PHPUnit 10.5.67。未加载 ext-zstd 时通过 3,154 项单元测试、18,770 个断言。加载 ext-zstd 0.19.1 后在两套隔离的 Docker GTID 主备执行单元、集成及兼容性套件，含 gh-ost 和 pt-online-schema-change，均无跳过。

| MySQL | binlog_row_metadata | 测试数 | 断言 | 结果 |
|---|---|---:|---:|---|
| 8.0.46 | MINIMAL | 4,857 | 68,853 | 通过 |
| 8.4.13 | FULL | 4,857 | 68,856 | 通过 |

- [BootstrapTest](tests/Integration/BootstrapTest.php) 对比严格模式开启和关闭的采集结果，检查会话和全局原值、源表定义、数据及日志状态。重开 SQLite 后订阅五条新增覆盖索引的 ALTER，只有显式同名组保留原索引。
- 使用独立测试账号验证权限边界。只读表、复制和临时表权限可探测普通表。严格模式下压缩表触发 1227，reset 保留原断点，首次初始化无断点。关闭探测可完成字典采集。加授 SESSION_VARIABLES_ADMIN 后重新开启探测，syncSchema 正确识别外键隐式索引。
- [ImplicitIndexDetectorTest](https://github.com/easy-swoole/mysql-cdc/blob/acc59ad97cba81546e8d50d838eef233ceed854d/tests/Unit/ImplicitIndexDetectorTest.php) 核对重试成功的 9 条 SQL，注入读取、设置、重建、恢复、ALTER 和清理故障。只有首次建副本的 3500 进入兼容流程，后续失败不重复建表，保留首个未解决的异常。

<a id="index-probe-results"></a>

### 临时表探测验证

基于 ac2ee3c 的工作区。PHP 8.5.11、PHPUnit 10.5.67。未加载 ext-zstd 时通过 3,145 项单元测试、18,744 个断言。加载 ext-zstd 0.19.1 后，使用两套独立的 Docker GTID 主备执行单元、集成和兼容性套件，均无跳过。

| MySQL | binlog_row_metadata | 测试数 | 断言 | 结果 |
|---|---|---:|---:|---|
| 8.0.46 | MINIMAL | 4,847 | 68,800 | 通过 |
| 8.4.13 | FULL | 4,847 | 68,803 | 通过 |

- [采集与回放](tests/Integration/BootstrapTest.php) 验证了 S309 的四种建表路径。开启探测并重开 SQLite 后，新增覆盖索引只在显式组保留原索引。32 张表串行和并发快照完全一致，探测前后源表定义、行、GTID 集合及文件位点均相同。继续订阅，覆盖 fx 和 fzy 后复用 fx，最终索引与 SHOW INDEX 一致。
- [失败与恢复](tests/Integration/XaTest.php) 验证受限账号可直接续读。缺少临时表权限时 syncSchema 和 reset 均失败，断点和待决 XA 不变，随后收到 XA COMMIT 可正常交付。当时尚未实现压缩表重试，压缩表首次探测失败未写入断点。现行规则见 [S317 至 S321](#probe-privileges)。
- [单元测试](https://github.com/easy-swoole/mysql-cdc/blob/acc59ad97cba81546e8d50d838eef233ceed854d/tests/Unit/ImplicitIndexDetectorTest.php) 覆盖候选筛选、转义、去重、分批、索引清单不一致及清理失败。另在两版 MySQL 为仅有复制和读表权限的账号加授库级 CREATE TEMPORARY TABLES，实测 32 个显式索引和 1 个隐式外键索引分两批探测，快照保留全部 33 个索引，仅标记 generated_fk。

<a id="member-results"></a>

### 成员、结构与 SQL 验证

基于 57d404f 的本轮工作区。PHP 8.5.11、PHPUnit 10.5.67。无 ext-zstd 的单元测试通过 3,132 项、18,704 个断言。加载 ext-zstd 0.19.1 后，在两套隔离的 Docker 主从上执行单元、集成与兼容性套件，含 gh-ost 1.1.11、pt-online-schema-change 3.7.2。两套均无跳过。

| MySQL | binlog_row_metadata | 测试数 | 断言 | 结果 |
|---|---|---:|---:|---|
| 8.0.46 | MINIMAL | 4,831 | 68,713 | 全部通过 |
| 8.4.13 | FULL | 4,831 | 68,716 | 全部通过 |

- S302、S303。[成员原值](tests/Unit/MemberValueTest.php)覆盖稀疏镜像、空成员、ENUM 0、64 位位图、局部更新事件和跨块 XA 恢复。[实机回放](tests/Integration/SubscribeTest.php)把缓存阈值降为 1 字节，写入 n=10、s=0、e=2，再更新为 11、1、1。两侧 s 都展示为空串。依次执行逆向和正向 SQL，两版 MySQL 读回的 n、s+0、e+0 分别为 (10,0,2) 和 (11,1,1)。
- S304 至 S306。[布局校验](tests/Unit/RowDecoderTest.php)覆盖两套独立序号和清单边界。[订阅重试](tests/Unit/SubscriptionSessionTest.php)中字符集冲突、宽度冲突都拒绝确认，纠正后收到原字节 E9。[回滚用例](tests/Unit/RollbackTest.php)对三个完整流入口重放同一异常序列。
- S307、S308。[SQL 用例](tests/Unit/SqlTest.php)检查换键、历史版本、释放和参数顺序。本地另以同一事件预热一次，每轮生成 5,000 条单主键 DELETE，取 5 轮中位数。8、128、512 列在 57d404f 分别为 7.32、50.53、193.87 ms，本轮为 3.35、3.41、3.44 ms。仅测 SQL 生成，不含事件解码、网络、数据库执行或结构首次构建。
- S309。[外键索引实测](tests/Integration/BootstrapTest.php)在两版 InnoDB 上得到下表结果。四张表起初各有索引 k(a)，随后新增 ab(a,b)。表名、约束名和索引名统一后，前两种 SHOW CREATE 结果相同。

| 起始建表方式 | MySQL 新增 ab 后 | 连续解析与已知来源的 SQLite 重开 | 从现存字典初始化再解析 ALTER |
|---|---|---|---|
| 外键自动建立 k | ab | ab | ab、k |
| 显式创建与约束同名的 k | ab、k | ab、k | ab、k |
| LIKE 复制第一张表 | ab | ab | ab、k |
| 自动建索引后先删除外键 | ab | ab | ab、k |

后三列出现差异的根因是仅凭标准字典无法判定 k 的来源。默认关闭探测时仍适用，开启后的行为见 [S310 至 S316](#index-probe-cases)。多保留的普通索引不会被选作唯一定位键，但后续同名建索引可能触发重复索引错误。此项记录实测边界，未承诺从字典还原隐式来源。

<a id="contract-results"></a>

### 名称、异常与确认验证

以 d32ebcf 为基线。PHP 8.5.11、PHPUnit 10.5.67，未加载 ext-zstd 时通过 3,103 项单元测试和 18,590 个断言。加载 ext-zstd 0.19.1，使用 gh-ost 1.1.11、pt-online-schema-change 3.7.2 和两套隔离的 Docker 主从实例执行默认套件，均无跳过。

| MySQL | 单元、集成和兼容性测试总数 | 断言 | 结果 |
|---|---:|---:|---|
| 8.0.46 | 4,800 | 68,564 | 全部通过 |
| 8.4.13 | 4,800 | 68,567 | 全部通过 |

- S292、S293。[独立结构用例](tests/Unit/Schema/SchemaRepositoryTest.php)比较显式名称、会话默认名称和数字编号。两版 MySQL 另以 UTF8_GENERAL_CI 建库，核对真实字典和重载快照演进结果。初始库、表、列均为 utf8mb3_general_ci。表转换为 utf8mb4 后，TEXT 扩为 MEDIUMTEXT，VARCHAR(8) 长度不变，库默认值不变。
- S294 至 S298。[普通事务和 XA](tests/Unit/TransactionBoundaryTest.php)、[载荷](tests/Unit/TransactionPayloadTest.php)及[快照窗口](tests/Unit/BinlogScannerTest.php)使用构造报文验证异常类型、位置、断点及错误顺序。真实压缩组的超限、恢复和 XA 由[历史回放](tests/Integration/HistoryTest.php)验证。
- S299 至 S301。[批量确认](tests/Unit/CheckpointBatchTest.php)用 SQLite 触发器记录实际写入。第三笔失败后重放，交付次序为 1、2、3、1、2、3，成功批次仅提交一次 P3。另测 DDL 和心跳提前提交。[断线恢复](tests/Docker/RecoveryTest.php) 4 项、206 个断言和[十万行负载](tests/Workload/RowStreamTest.php) 4 项、26 个断言均通过。
- 另在两版 MySQL 各运行[列重排与轮转恢复](tests/Workload/ReplayTest.php)及[四种扫描模式对照](tests/Workload/ScanTest.php)，各通过 2 项、26,504 个断言。回放 10,000 行，5,000 行处重启、改列序并跨文件续读。四种模式分别扫描同一段 4,352 个物理事件，共 33,743,104 字节。
- [空闲换源](tests/Integration/GtidFailoverTest.php)首轮发现两个副本各有 6 个独立初始化 GTID，其中包含测试库建库语句。重建隔离拓扑并核对主备集合相等后，保留原有零交付断言，新增集合前置检查并复跑完整套件。

<a id="boundary-results"></a>

### 排序规则、事务边界和展开限制验证

以 b64b906 为基线。PHP 8.5.11、PHPUnit 10.5.67，临时加载 ext-zstd 0.19.1，在两套隔离的 Docker 主从环境执行默认套件，包含 gh-ost 1.1.11 和 pt-online-schema-change 3.7.2。两版均无跳过。

| MySQL | 单元、集成和兼容性测试总数 | 断言 | 结果 |
|---|---:|---:|---|
| 8.0.46 | 4,785 | 68,102 | 全部通过 |
| 8.4.13 | 4,785 | 68,105 | 全部通过 |

随后补齐未知编号、跨文件和提前停止的单元用例，复跑单元套件。未加载 ext-zstd 时 3,093 项、18,140 个断言通过，加载后 3,093 项、18,169 个断言通过。另行执行[断线和恢复](tests/Docker/RecoveryTest.php) 4 项、206 个断言和[十万行负载](tests/Workload/RowStreamTest.php) 4 项、26 个断言，均通过。

- S280、S281。[重建库实测](tests/Integration/SubscribeTest.php)逐项对照两版各 286 个排序规则，重开 SQLite 后断言文本主键 DELETE 使用 utf8mb4_general_ci。[未知编号](tests/Unit/SubscriptionSessionTest.php)在必须用到默认值时停止且不推进位点。
- S282 至 S287。[边界用例](tests/Unit/TransactionBoundaryTest.php)对照订阅、跳转、只读行和结构扫描，覆盖同一段普通及载荷内的错误事件。实际 128 字节的组分别声明 127、129 和 128，前两次没有回调，第三次只交付一次。
- S288 至 S291。[载荷用例](tests/Unit/TransactionPayloadTest.php)检查声明值、跨块累计、末块和过滤。[压缩事务实测](tests/Integration/HistoryTest.php)插入 300,000 字节文本，分别将单事件或累计上限设为 65,536。读取、订阅和跳转均保留原断点。放宽到 400,000 后读回完整原文，再收到下一笔。

<a id="ddl-default-results"></a>

### 语句默认值与消费入口验证

以 e24066c 为修改基线。PHP 8.5.11、PHPUnit 10.5.67，未加载 ext-zstd 时单元测试 3,070 项、17,943 个断言通过。临时加载 ext-zstd 0.19.1，使用 gh-ost 1.1.11 和 pt-online-schema-change 3.7.2，在两套隔离 Docker 主从环境执行默认套件，均无跳过。

| MySQL | 单元、集成和兼容性测试总数 | 断言 | 结果 |
|---|---:|---:|---|
| 8.0.46 | 4,765 | 67,576 | 全部通过 |
| 8.4.13 | 4,765 | 67,579 | 全部通过 |

另跑[双版本断线与重启恢复](tests/Docker/RecoveryTest.php)共 4 项、206 个断言，以及[本地十万行回放](tests/Workload/RowStreamTest.php)共 4 项、26 个断言，均通过。十万笔独立事务逐笔确认与每千笔确认，SQLite 位点分别更新 100,000 和 100 次，最终位点一致。

- S270 至 S274。[独立结构回放](tests/Unit/Schema/SchemaRepositoryTest.php)区分未写 DEFAULT、常量和表达式。[双连接实测](tests/Integration/SubscribeTest.php)用两个会话轮流执行 8 条建表和改表语句，每次确认后重读 SQLite，与同一位点的 syncSchema() 采集结果比较列和排序规则。另从 DDL 断点重新订阅，逆向、正向各更新一行，时间戳保持 2020-01-02 03:04:05.123。
- S275 至 S277。[数字列名](tests/Unit/SqlTest.php)核对正反向 DML 的严格类型。[换源](tests/Integration/GtidFailoverTest.php)覆盖待决 XA 和首次回调异常，[位置跳转](tests/Integration/HistoryTest.php)验证工作库演进与恢复。
- S278、S279。[事件格式](tests/Unit/EventTest.php)覆盖四种解码模式和两种校验设置。[内部事件](tests/Unit/TransactionPayloadTest.php)拒绝空 XID。[物理定位与结构扫描](tests/Unit/BinlogScannerTest.php)使用同一组事件验证两种模式的职责边界。

<a id="handoff-results"></a>

### 换源进度、载荷校验与单事件限额

以 39d1c1d 为修改基线，PHP 8.5.11、PHPUnit 10.5.67。未加载 ext-zstd 时，单元测试 3,057 项、17,867 个断言通过。临时加载 ext-zstd 0.19.1 后，默认套件共 4,750 项、67,432 个断言通过，无跳过。包含单元测试 3,057 项、MySQL 8.4.13 集成测试 1,682 项和兼容性测试 11 项。另跑 [Docker 恢复](tests/Docker/RecoveryTest.php)，MySQL 8.0 和 8.4 共 4 项、206 个断言通过。

- S260 至 S262。[换源回放](tests/Unit/GtidRecoveryTest.php)覆盖首组前轮转、连续断开、候选耗尽及空组、XA 处理。[主备实测](tests/Integration/GtidFailoverTest.php)核对候选空闲心跳、待决 XA、历史列名和首次回调失败后的断点。
- S263 至 S267。[载荷回放](tests/Unit/TransactionPayloadTest.php)分别构造缺少展开长度、空尾块、跨块头、异常终态和组长冲突。[真实压缩行](tests/Integration/HistoryTest.php)写入 300,000 字节的重复字符。上限 65,536 时只读行流、订阅和文件跳转均停止且保留断点。改为 400,000 后重开，依次收到原行和下一组标记行。
- S268、S269。[JSON 差异](tests/Unit/PartialJsonTest.php)核对数组位置规则。[模拟复制连接](tests/Unit/SubscriptionRunnerTest.php)按 8.0.25、8.0.26 和 8.4.0 返回版本并核对查询及会话变量。版本切换点使用模拟报文验证。在线改表使用 gh-ost 1.1.11 和 pt-online-schema-change 3.7.2。

### 接口目录与命名验证

[S226](#access-cases) 接口迁移后，独立 PHP 进程按 PSR-4 加载 src 下全部 173 个类型，核对声明名称和实际路径。10 个事件体实现 EventDataInterface，9 个语句类实现 DdlStatementInterface。[日志回放](tests/Unit/BinlogStreamTest.php)和 [DDL 解析](tests/Unit/Schema/DdlParserTest.php)新增接口断言。完整单元测试通过 3,025 项，共 17,520 个断言。

<a id="lifecycle-results"></a>

### 消费生命周期与 XA v4 验证

基于 22462a1 的重构工作区，PHP 8.5.11、PHPUnit 10.5.67。运行 `vendor/bin/phpunit --testsuite unit`，3,025 项通过，17,505 个断言。未加载 ext-zstd，覆盖原样载荷、缺少扩展和超限优先级。本轮未运行 Docker、真实 ZSTD 解压或大规模故障验证。下方以往版本的实机结果不计入本次重构。

- S248 至 S251、S259。[连续性](tests/Unit/ContinuityTest.php)、[压缩组](tests/Unit/TransactionPayloadTest.php)、[事件缓存](tests/Unit/EventBufferTest.php)和[批次确认](tests/Unit/CheckpointBatchTest.php)核对文件头、限额、释放和停止顺序。另在本地串行回放 1 字节、4 MiB、1 字节 MEDIUMBLOB，文件阈值 1 字节，回调读取字段后不保留集合。每次 XID 后请求下一事件时 `memory_get_usage()` 均为 4,605,832 字节。绝对值仅作本次采样记录。
- S252 至 S255。[语句上下文](tests/Unit/StatementContextTest.php)覆盖跨块、过滤末行、倒序及中途转文件。[XA 分块](tests/Unit/XaChunkTest.php)和[报文](tests/Unit/XaTest.php)核对错误、版本和删除时机。
- S256 至 S258。[事务元数据](tests/Unit/TransactionMetadataTest.php)验证准备段与终态使用不同 GTID 和提交时间。[XA 分块](tests/Unit/XaChunkTest.php)核对授权缺失和空分支。[局部 JSON](tests/Unit/PartialJsonTest.php)逐行交替差异列、完整文档与两种 null。

以下本地样本每笔共享一条 300 KiB 来源 SQL，单个 INT 列，按指定阈值构造集合，再将事件块顺序解码至默认 8 MiB 的新缓冲区。记录块总字节和恢复集合保留时 PHP 内存增量，不含 SQLite、文件外层和下游。未测峰值或吞吐。

| 行数 | 构造时缓存阈值 | 块数 | 编码字节 | 恢复内存增量（字节） |
|---:|---:|---:|---:|---:|
| 100 | 1 字节 | 100 | 360,105 | 485,584 |
| 100 | 16 KiB | 4 | 320,145 | 389,584 |
| 100 | 8 MiB | 2 | 319,329 | 379,392 |
| 5,000 | 1 字节 | 5,000 | 2,961,105 | 8,868,944 |
| 5,000 | 16 KiB | 137 | 937,014 | 3,751,992 |
| 5,000 | 8 MiB | 10 | 889,301 | 3,616,800 |

强制每行一个块时，每块仍各自恢复表结构和 PHP 对象。最后一列最高约 8.46 MiB，事件估算仍在 8 MiB 以内，因此恢复时没有转文件。容量规划须计入这些额外开销。软阈值不能作为进程内存上限。

<a id="extended-results"></a>

### 正则、文件跳转、扩展事件与兼容性验证

基于 3d28910 的工作区，含 S227 至 S247。PHP 8.5.11、PHPUnit 10.5.67。原 PHP 环境与临时加载 ext-zstd 0.19.1 的环境分别执行 `vendor/bin/phpunit --testsuite unit`。双版本各使用一对隔离的 GTID 主备，指定受限订阅账号和实际工具后运行 `vendor/bin/phpunit --testsuite integration,compatibility`。各行独立计数，均无失败或跳过。

| 环境 | 通过项数 | 断言数 |
|---|---:|---:|
| 单元，不加载 ZSTD | 3,000 | 17,234 |
| 单元，加载 ZSTD | 3,000 | 17,238 |
| MySQL 8.0.46，集成与兼容性 | 1,692 | 49,518 |
| MySQL 8.4.13，集成与兼容性 | 1,692 | 49,521 |

- [表匹配](tests/Unit/TableFilterTest.php)与[组边界](tests/Unit/BinlogScannerTest.php)验证精确和正则组合、错误、匿名及普通组、组内位置、截断和目标复核。[真实日志](tests/Integration/HistoryTest.php)验证跳过改列与 XA 准备、跨文件恢复及失败时原状态不变。
- [压缩载荷](tests/Unit/TransactionPayloadTest.php)和[JSON 差异](tests/Unit/PartialJsonTest.php)覆盖按块重组、错误帧、数组路径、空容器和稀疏列。实机压缩组含两行，物理计数 2，确认位置等于外层事件末尾。局部更新与压缩联合测试中，逆向参数保留 `123.450`，MySQL 执行后返回 `123.45`。MINIMAL 缺少旧文档时抛错且断点不动。
- 两个版本各含 11 项兼容性测试，314 个断言。6 种列字符集、非 UTF-8 客户端改非 ASCII 列名明确停止、两种影子表过滤场景、gh-ost 1.1.11 和 pt-online-schema-change 3.7.2 实际执行加列。核对标记行、列序、类型、字符集、排序规则、可空性及主键。覆盖范围限于这些输入，未自动识别工具或隐去其变更。
- 另在 MySQL 8.0.46 关闭 GTID、关闭校验码、使用 FULL 元数据、全局开启压缩和 PARTIAL_JSON，运行[扩展事件筛选](#compatibility-cli)。5 项通过，45 个断言。要求开启 GTID 的 1 项跳过，已在两套 GTID 环境通过。此轮不含第六批规模、长稳或专项故障注入。

<a id="metrics-results"></a>

### 事务元数据、延迟和订阅计数验证

基于 3d28910 的工作区，PHP 8.5.11、PHPUnit 10.5.67。执行 `php vendor/bin/phpunit --no-progress --testsuite unit`，通过 2,977 项测试、17,170 个断言。本轮使用构造事件、已有报文和本地模拟复制连接，未重新运行 Docker 集成测试。

| 场景 | 验证内容 |
|---|---|
| S227 至 S230 | [事务元数据](tests/Unit/TransactionMetadataTest.php)覆盖单时间、双时间、匿名和带标签组头、截断、时钟偏差和缺失时间。[XA 报文](tests/Unit/XaTest.php)及[分块恢复](tests/Unit/XaChunkTest.php)核对终态时间、物理字节和文件缓存计数 |
| S231 | [复制事件](tests/Unit/SubscriptionRetryTest.php)核对心跳、轮转和文件头。[GTID 换源](tests/Unit/GtidRecoveryTest.php)核对首个组头只计一次 |
| S232 至 S235 | [批量确认](tests/Unit/CheckpointBatchTest.php)核对回调、行数、处理进度和写入失败边界。[断线恢复](tests/Unit/DirectResumeTest.php)核对重放累计和退出重置。[分块恢复](tests/Unit/XaChunkTest.php)核对读取快照不会延长文件集合生命周期 |

<a id="access-results"></a>

### 访问成本、消费模式与模块分工验证

基于 a02d991 的工作区，PHP 8.5.11、PHPUnit 10.5.67。每个版本在独立 Docker 主备环境验证 GTID 切换和受限账号 2 项，再执行其余 1,673 项。下表按版本合计。

| 套件 | 通过项数 | 断言数 |
|---|---:|---:|
| 单元测试 | 2,966 | 17,000 |
| MySQL 8.0.46 集成测试 | 1,675 | 49,149 |
| MySQL 8.4.13 集成测试 | 1,675 | 49,152 |
| [Docker 断线、重启及强杀恢复](tests/Docker/RecoveryTest.php) | 4 | 206 |

- S219、S220。[文件缓存测试](tests/Unit/EventBufferTest.php)使用三种阈值。另在每次读入新块后破坏刚读过的载荷，连续正序、倒序仍可读完，跳回已淘汰块时校验失败。回调中截断文件后，下标和迭代两条路径都保留旧断点。
- S221 至 S223。[标识转换](tests/Unit/GtidRecoveryTest.php)验证相同 UUID 和序号的有标签与无标签组独立。[跳转测试](tests/Unit/SeekTest.php)验证改列、重用 XID、发布前后终止新分支及重开后交付。[XA 分块](tests/Unit/XaChunkTest.php)覆盖两种消费目的下的损坏与缺列优先级。
- S224 至 S226。独立进程按 PSR-4 加载 src 下 165 个类型，检查 Binlog 对 Runtime、Storage 和本组件 Protocol 的直接依赖为零。[回环连接](tests/Unit/DirectResumeTest.php)保留查询对象，核对正常返回和操作抛异常后主连接与工作连接均关闭，主连接阶段只登记一次。身份不符与建连故障分别见[字典测试](tests/Unit/SchemaSnapshotReaderTest.php)、[重连测试](tests/Unit/SubscriptionRetryTest.php)。本轮没有单独运行三节点组复制或满盘压力测试。

**本地读取采样**　每轮新建单列 INT 主键表的 INSERT 事件集合，阈值 16 KiB。写完后依次用 foreach、正序下标、倒序下标累加 id，三次均核对总和。下表为 5 轮中位数，单位毫秒，排除写入和网络时间。倒序从正序最后一个缓存块开始。结果只描述该样本，不作为耗时阈值。

| 行数 | foreach | 正序下标 | 倒序下标 |
|---:|---:|---:|---:|
| 500 | 0.619 | 0.643 | 0.649 |
| 1,000 | 1.511 | 1.525 | 1.591 |
| 2,000 | 2.375 | 2.585 | 2.568 |
| 10,000 | 11.957 | 12.752 | 13.193 |
| 100,000 | 116.112 | 126.264 | 128.348 |

同一进程从 500 到 100,000 行记录的 PHP 内存峰值均约 3.70 MiB。改动前相同表和阈值的 2,000 行正序下标单次采样为 2,147.03 毫秒。样本未测宽行、磁盘冷读及远距离随机跳读。频繁跨块跳读仍可能重复解码，批量处理优先使用 foreach。

<a id="seek-cost-results"></a>

### 跳转、传输和运行状态验证

基于 bb36dba 的本轮工作区。PHP 8.5.11、PHPUnit 10.5.67。每个 MySQL 版本单独执行主备切换及受限账号测试 2 项，再执行其余集成测试 1,673 项，下表按版本合计。

| 套件 | 通过项数 | 断言数 |
|---|---:|---:|
| 单元测试 | 2,954 | 16,799 |
| MySQL 8.0.46 集成测试 | 1,675 | 49,149 |
| MySQL 8.4.13 集成测试 | 1,675 | 49,152 |
| [Docker 断线及强杀恢复](tests/Docker/RecoveryTest.php) | 4 | 206 |

- S210 至 S212。[有限扫描](tests/Unit/BinlogScannerTest.php)以两个文件的偏移 300 验证前缀截取，目标组结束于 450，未预读下一事件。[重置范围](tests/Unit/GtidRecoveryTest.php)用 5,000 张表和 10,000 个离散区间的样本检查外库及本库 DDL。范围判断直接使用库上下文，未做内存或吞吐量基准测试。
- S213 至 S216。[工作库](tests/Unit/SeekTest.php)禁止改写正式结构表仍可发布 A:1-1003，另验首条 DDL 失败回滚与删除最后一张表。[分块恢复](tests/Unit/XaChunkTest.php)在不可创建事件文件的目录下验证跳转提交、回滚和缺块中止。[事务限额](tests/Unit/TransactionLimitTest.php)覆盖继承分支超限。[真实 XA 跳转](tests/Integration/XaTest.php)核对缺失授权、准备段、目标 GTID 和集合。
- S217、S218。[重连测试](tests/Unit/SubscriptionRetryTest.php)验证同码故障按连接来源区分，回调内处理位置 661、落盘位置 500，等待重连时均为 500。两版 Docker 均验证了[主备切换](tests/Integration/GtidFailoverTest.php)与正常订阅中断恢复。

本轮未重跑三节点组复制和专项负载测试，跳转发布瞬间的真实强杀仍按后续故障计划验证。

<a id="refactor-results"></a>

### 四批重构验证

PHP 8.5.11、PHPUnit 10.5.67，沿用 v9。每个 MySQL 版本的集成测试分两次执行，先运行两节点换源和受限账号用例，再单独运行其余 1,673 项。下表按版本合计。

| 套件 | 通过项数 | 断言数 |
|---|---:|---:|
| 单元测试 | 2,938 | 16,709 |
| MySQL 8.0.46 集成测试 | 1,675 | 49,149 |
| MySQL 8.4.13 集成测试 | 1,675 | 49,152 |
| [Docker 断线及强杀恢复](tests/Docker/RecoveryTest.php) | 4 | 206 |

- S198 至 S200。[换源回放](tests/Unit/GtidRecoveryTest.php)以 5,000 张表和 10,000 个离散区间验证对象复用与工作副本隔离。3 笔一批只写一次。同文件同偏移、旧 UUID 错误时，整笔 DDL 回滚。
- S201 至 S203。[同源恢复](tests/Unit/DirectResumeTest.php)、[窗口验证](tests/Unit/BinlogScannerTest.php)和[结构刷新](tests/Unit/SeekTest.php)分别检查起点、外库 DDL 所在区间和历史 XA 列名。两版 MySQL 均通过[受限账号建点及主备接续](tests/Integration/GtidFailoverTest.php)。
- S204 至 S206。[本机回环协议测试](tests/Unit/SubscriptionRunnerTest.php)验证在 B 的资格查询期间停止不会联系 C，继续时只有合格的 C 收到复制请求。[轮转验证](tests/Unit/GtidRecoveryTest.php)拒绝重复真实轮转和错配模拟轮转。三候选顺序使用模拟报文，真实主备测试使用两个节点。
- S207 至 S209。[工作库发布](tests/Unit/SeekTest.php)和[分块恢复](tests/Unit/XaChunkTest.php)验证失败回滚、同名 XID 重用、部分镜像与损坏块的报错顺序，以及中途从内存转入文件的事件内容和顺序。

本轮未重跑三节点组复制和大规模负载测试。表数量和区间数量来自构造样本，不代表吞吐量测试结果。

<a id="v9-results"></a>

### v9 工作区验证

PHP 8.5.11、PHPUnit 10.5.67。各套件独立统计，集成测试使用隔离的本机 Docker 实例。

| 套件 | 通过项数 | 断言数 |
|---|---:|---:|
| 单元测试 | 2,927 | 16,547 |
| MySQL 8.0.46 集成测试 | 1,675 | 49,144 |
| MySQL 8.4.13 集成测试 | 1,675 | 49,147 |
| [Docker 断线与强杀恢复](tests/Docker/RecoveryTest.php) | 4 | 206 |
| [三节点组复制](tests/Docker/GroupReplicationTest.php)，每个版本，GTID 模式 | 1 | 17 |

- [链式回调](tests/Unit/SubscriptionCallbacksTest.php)覆盖注册、覆盖、清除、运行中更改和重新订阅。[XA 跳转](tests/Integration/XaTest.php)验证跳转时的缺失授权独立于订阅。[SQLite 整理](tests/Unit/XaChunkTest.php)验证空闲页减少、锁冲突、文件缺失或损坏和待决块恢复。
- [集合与协议](tests/Unit/GtidSetTest.php)核对普通和带标签的二进制区间、准入差集与候选耗尽。[恢复回放](tests/Unit/GtidRecoveryTest.php)在第 6 组 BEGIN 后中断，批量为 3 时回调顺序为 `1,2,3,4,5,4,5,6`。另注入首次换源提交失败，重开后仍为旧源、旧结构和原集合。
- [两节点复制](tests/Integration/GtidFailoverTest.php)使用 `CDC_TEST_PORT` 和同源副本 `CDC_REPLICA_PORT`。源端准备 XA 后继续提交普通事务，副本追平时只有心跳，旧断点保持不变。首次交付失败后保留待决 XA。通过 NEXT 再次接续，按顺序收到 XA 历史行 `n=10`、改列 DDL、新行 `amount=30`。8.4 使用 blue 标签。补测副本轮转后收到 40、切回原主收到 50，两版各单独运行 2 项、36 次断言通过。两版均以 `CDC_SUBSCRIBER_USER` 和 `CDC_SUBSCRIBER_PASSWORD` 单独验证受限账号建点、重置、刷新和首次订阅。该账号仅有 REPLICATION SLAVE、REPLICATION CLIENT 及目标库 SELECT、SHOW VIEW。
- V06 以 100 张表验证普通写入、成员重新加入和并发 ALTER。8.0.46 的两笔写入之间，GTID 107 的组从 26514 到 26947，事件为 GTID、BEGIN、VIEW_CHANGE、COMMIT。8.4.13 同场景未观察到视图变更组。成员加入时两版都只交付 101、102，落盘集合与组尾的源端集合一致。窗口出现 ALTER 时拒绝采集，原断点保持不变。未观察到 TRANSACTION_CONTEXT 或 IGNORABLE。[异常组用例](tests/Unit/ViewChangeTest.php)单独检查截断、混合和未知事件。
- 双节点测试没有执行数据库选主。V10 三节点十万笔负载、S185 大文件流量测量、所有换源与重建阶段的进程强杀仍需专项验证。

<a id="direct-results"></a>

### v8 直接续读验证

PHP 8.5.11、PHPUnit 10.5.67 下运行 `php vendor/bin/phpunit --testsuite unit`，2,898 项测试、16,065 次断言通过。

- [DirectResumeTest](tests/Unit/DirectResumeTest.php) 通过本机回环连接模拟 MySQL，核对实际发出的复制命令。S28 的断点为 943718400，独立恢复只查询元数据，三个流式入口与有限扫描直接请求该位置。断线后使用新确认位置。模拟轮转起点不符、首事件断档、CRC32 损坏均停止且不重连。S96、S97 只在定位时探测文件头，未命中不补扫，命中后演进流从原断点读取。
- S159 覆盖自动重连、新建实例恢复和损坏 XA 块。前两组回调行 ID 为 `102,102,100`，最后一笔对应准备 G100、提交 G103。损坏组停在 G101 之后，保留待决分支。新建实例用例未实际强杀进程。
- [SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php) 覆盖 S160 的同类型列重排。[ContinuityTest](tests/Unit/ContinuityTest.php) 和协议用例覆盖 S161 的窗口规则、空区间和有界读取。已更新集成及 Docker 用例，本轮未运行。模拟偏移没有生成 900 MiB 文件，V01 实测仍待执行。

> 以下为变更前的历史实测。旧用例中的前缀扫描、摘要比对及其耗时仅反映当时版本。

<a id="architecture-results"></a>

### 本轮架构调整验证

以 `cce6379` 之后的工作区为准。PHP 8.5.11、PHPUnit 10.5.67，两个隔离 MySQL 实例均开启 GTID，使用 MINIMAL 表元数据。

| 套件 | 通过用例 | 断言 |
|---|---:|---:|
| 单元测试 | 2,888 | 15,569 |
| MySQL 8.0.46 集成测试 | 1,674 | 49,116 |
| MySQL 8.4.13 集成测试 | 1,674 | 49,119 |
| 独立 Docker 恢复测试 | 4 | 210 |

- [RollbackTest](tests/Unit/RollbackTest.php) 验证决策严格返回值、异常与停止、损坏载荷不进入决策、重复准备和定点删除。[SeekTest](tests/Unit/SeekTest.php) 验证刷新前准备的行继续使用 `price`，刷新后的行使用 `amount`，并逐条核对生成的 SQL。
- [SqlTest](tests/Unit/SqlTest.php) 覆盖联合键变更、部分镜像、二进制、SET、自动时间列和 DDL 操作分类。[SubscribeTest](tests/Integration/SubscribeTest.php) 在六种排序规则上分别使用文本主键和复合唯一键，以预处理与纯文本逆向再正向执行。每一步核对目标行和对照行。
- [SubscribeTest](tests/Integration/SubscribeTest.php) 和 [XaTest](tests/Integration/XaTest.php) 验证跨文件跳转、重置拒绝后续相关 DDL、缺失 XA 决策及同名分支重用。离线用 SQLite 触发器使合并失败，核对旧状态与重试结果。模拟持锁者退出后，下次持锁者清理残留工作文件。
- 上表按套件统计，规模测试单列。S51 至 S158 中仍有组合待验收。跳转发布期间的真实强杀、独立恢复库全字段回放、大规模定位成本仍需专项验证。独立 Docker 恢复测试覆盖正常订阅中的故障。

<a id="buffer-results"></a>

### S145 至 S158 验证记录

- S145 至 S148。[TableFilterTest](tests/Unit/TableFilterTest.php) 覆盖精确表名、排除优先、大小写、混合回滚、改名进出范围及物理字节限制。准备 A、B 的保留行数为 1、0。重启更换过滤规则后只交付 A 的原有 t 行，B 不进入缺失决策，结束后无待决记录。
- S149 至 S154。[EventBufferTest](tests/Unit/EventBufferTest.php) 强制文件缓存，核对交错迭代、下标、逆向原下标、匿名文件链接数、不可用目录、文件截断、回调失败和跳转缓存策略。[SubscribeTest](tests/Integration/SubscribeTest.php) 在两个版本上分别以两个独立实例共用一个目录，跨库事务分别得到 id=10 和 20，清空第二个实例不影响第一个。缓存阈值 1 字节时强杀停在第 5 笔回调的进程，恢复只交付 4、5。[RecoveryTest](tests/Docker/RecoveryTest.php) 在同样阈值下验证断线重放及源端重启。
- S155 至 S158。[XaChunkTest](tests/Unit/XaChunkTest.php) 将 3 行拆成 3 块，COMMIT 和 ROLLBACK 均只交付一次，删除后保留的事件仍可读取。缺块、换序、坏块及替换成另一个有效块均停止。通过 SQLite 触发器中断第二块写入及终态确认，核对回滚结果。[FloatPrecisionTest](tests/Unit/FloatPrecisionTest.php) 核对多块浮点和二进制字节。[SeekTest](tests/Unit/SeekTest.php) 中断块发布后旧块逐字节不变，重试后同名 A 和未变化的 B 分别还原 4 和 2。双版本 [XaTest](tests/Integration/XaTest.php) 强制文件缓存，验证 XA 恢复后的来源 SQL 和二进制镜像。
- [RowStreamTest](tests/Workload/RowStreamTest.php) 另计 4 项、26 个断言。单整型列、8 MiB 缓存阈值、单笔 10 万行，拆成 100、1,000、10,000 个行事件，每组回调一次，逐行校验 id 和最终位点。一次本地采样 PHP 峰值依次为 23.0、23.1、23.1 MiB。另测 10 万笔单行事务。数据由本地构造，不能推算宽表内存上限或线上吞吐。磁盘写入失败通过不可用目录和 SQLite 触发器验证，未执行真实满盘实验。

<a id="runtime-results"></a>

### S131 至 S144 验证记录

- S131 至 S134。[批量确认](tests/Unit/CheckpointBatchTest.php) 组合轮转、真实文件头样本和心跳，核对旧批次及新文件头两次分别确认。[连续性](tests/Unit/ContinuityTest.php) 检查提前 EOF 的目标位置及实际进度。[重连分类](tests/Unit/SubscriptionRetryTest.php) 用构造的异常验证 1040、1053、1317、3169 的阶段，覆盖带驱动 I/O 前缀的反例。[配置](tests/Unit/ConfigTest.php) 核对 20、200 和 5000 毫秒对应的心跳上限。未测真实调度延迟，也未在源端逐一触发上述错误码。
- S135 至 S137。离线核对状态快照、时间、首笔与第二笔确认、停止及重试次数。[Docker 恢复](tests/Docker/RecoveryTest.php) 在两个版本上断开复制连接，决策期间两处位置均为 P3，待写 0，总重连 0，连续失败 1。恢复后总重连 1，连续失败 0。回调停止时可见 STOPPING，退出后 IDLE。
- S138 至 S140。[批量确认](tests/Unit/CheckpointBatchTest.php) 复用带标签 GTID 报文，验证普通批次、匿名组、XA 两阶段、缺失决策、轮转及结构刷新。通过 SQLite 触发器中止写入，原位点和 GTID 一起保留。[本地断点](tests/Unit/CheckpointStoreTest.php) 拒绝旧版本和非法标识。[双版本集成](tests/Integration/SubscribeTest.php) 跨文件跳到第三组前得到第二组 GTID，重置到第四组后得到第四组 GTID。
- S141 至 S144。[事务限额](tests/Unit/TransactionLimitTest.php) 覆盖同一 ROWS 多行、DDL 与 DML 共用额度、物理组长度恰好达标及超出一字节、XA 重启后收紧限额再放宽。无 GTID 时从 BEGIN 计入同组外库字节。跳转工作库先建表再恢复继承的超限准备段时，正式结构、待决 XA 和位点均未改变。双版本实测以两行上限读取三行事务，订阅和跳转均拒绝且正式断点不变，未进入断线回调。只读入口可读，放宽到三行可完成跳转。没有据此推算安全内存上限。

<a id="disconnect-results"></a>

### S121 至 S130 验证记录

- [SubscriptionRetryTest](tests/Unit/SubscriptionRetryTest.php) 共 25 项，验证重连次数、三个阶段、严格返回值、异常对象、半笔事务丢弃、等待期间 stop、已加载断点丢失与各入口不配置重连时的行为。以构造的报文和异常验证计数归零、证书和协议错误分类。使用本机未监听端口触发建连失败。
- [RecoveryTest](tests/Docker/RecoveryTest.php) 的 LiveReconnect 在 MySQL 8.0.46、8.4.13 各运行一次。首次 AUTO 先观察到 CONNECT 1、2，再启动容器并建点。错误密码返回 1045，业务回调主动抛出 mysqli 超时异常时原样向上传播，两者均未进入断线决策。原有历史重建用例也检查了摘要不符时不重连。
- 终止复制连接时，批量 3 的决策读取 P3，持锁期间同实例及其他实例均无法接管。重连后完整交付序列为 1、2、3、4、5、4、5、6。逐笔模式使用 id 7、8、9 对照 S127，7 未重发，8 按 n 解码，改表后 9 按 amount 解码。
- 准备 id=10 的 XA 分支后交付普通行 11，重启源端容器。断线决策期间仍有一条待决记录，源端恢复后提交 XA，最终交付顺序为 11、10，待决数为 0，严格恢复得到相同断点。服务端可能先用 EOF 结束常驻流，须与有限扫描结束和未知响应分开处理。

<a id="checkpoint-results"></a>

### S111 至 S120 验证记录

- 第一步通过 2,799 项单元测试。[SeekTest](tests/Unit/SeekTest.php) 使用 SQLite 触发器统计工作库 UPDATE，跳过 1,001 笔普通写入和 1,001 笔空事务时共 0 次。另一组依次处理建表、XA 准备、XA 提交及普通写入，只更新 3 次，末笔时间为 456。
- 第二步由 [ConfigTest](tests/Unit/ConfigTest.php) 和 [CheckpointBatchTest](tests/Unit/CheckpointBatchTest.php) 验证默认值、数量、心跳、停止、异常重放、回滚、轮转、缺失决策与 SQLite 写入失败。S117 中断后仅重放未确认的 106 及后续事务，106 的行使用 `amount`，107 恢复准备段时使用 `id`。交错序列只写 P103、P105、P107、P108。
- S116 在 MySQL 8.0.46 和 8.4.13 上由 [SubscribeTest](tests/Integration/SubscribeTest.php) 各启动独立 PHP 消费子进程，批量 3，刷新间隔 60 秒。第 5 笔回调内阻塞，父进程核实 P3 后发送 SIGKILL。重新打开断点仍为 P3，续订仅交付 4、5，正常停止后为 P5。这里强杀的是消费进程，未模拟整机断电。
- S120 与 V08 共用 [RowStreamTest](tests/Workload/RowStreamTest.php)。全套 4 项、26 次断言通过。另将 10 万笔单行事务独立重复 3 轮，每轮先逐笔再合并，下表取中位数。两条路径均依序交付 id 1 至 100,000，末位点及历史摘要完全相同。

| 每批业务事务数 | 位点 UPDATE 次数 | 耗时毫秒 | 每秒事务数 | PHP 峰值 |
|---:|---:|---:|---:|---:|
| 1 | 100,000 | 4,949.1 | 20,206 | 11.1 MiB |
| 1,000 | 100 | 1,842.1 | 54,286 | 11.1 MiB |

本地临时目录使用 WAL 和 `synchronous=FULL`，计时包含输入构造、解码、同步回调、SQLite 提交及统计写入的触发器。间隔设置为 60 秒以隔离数量条件。未计网络及实际下游 I/O，不能从这组数据推算生产吞吐或 SQLite 单独耗时。

<a id="header-results"></a>

### S101 至 S110 验证记录

- S101、S102 由 [BinlogScannerTest](tests/Unit/BinlogScannerTest.php) 检查提前轮转没有交付或继续读取，[SqlTest](tests/Unit/SqlTest.php) 和 [FloatPrecisionTest](tests/Unit/FloatPrecisionTest.php) 检查零符号、逆向参数及 XA 恢复值。
- S103 至 S106 由 [SeekTest](tests/Unit/SeekTest.php) 和 [BinlogScannerTest](tests/Unit/BinlogScannerTest.php) 校验三态集合、断点摘要和二分边界。在 100 个模拟文件中，最新文件头已命中时，遍历全部分界点，每次最多再探测 7 次。[SubscribeTest](tests/Integration/SubscribeTest.php) 在两版 MySQL 各轮转 6 次，定位第 3 组得到 id=3，重置到第 4 组之后读到第 5 组。百文件的建连次数与流量仍需实测。
- S107、S108 由 [SchemaSnapshotReaderTest](tests/Unit/SchemaSnapshotReaderTest.php) 验证并发上限、乱序完成、来源冲突和异常收尾。[BootstrapTest](tests/Integration/BootstrapTest.php) 在两版 MySQL 对比串行和并发快照。
- S109、S110 由 [ContinuityTest](tests/Unit/ContinuityTest.php) 和 [SubscriptionSessionTest](tests/Unit/SubscriptionSessionTest.php) 验证心跳、集合变化、缺失集合和连续轮转。实机订阅与[独立恢复测试](tests/Docker/RecoveryTest.php) 按源端文件头实际结束位置核对断点。

**V05 结构读取采样**　在本机隔离的 MySQL 8.4.13 上运行 [SnapshotTest](tests/Workload/SnapshotTest.php)，每张表有主键和一个普通索引。下表记录第二轮完整采样。两轮均通过，每轮 1 项、21 次断言，三个规模的串行与并发快照逐项相同。

| 表数 | 每种路径 SHOW CREATE 次数 | 单连接毫秒 | 4 连接毫秒 |
|---:|---:|---:|---:|
| 100 | 100 | 55.3 | 20.3 |
| 1,000 | 1,000 | 513.9 | 152.9 |
| 5,000 | 5,000 | 2,478.8 | 754.0 |

每档先串行再并发，缓存可能影响结果。计时含字典查询、临时连接和索引解析，未计入主连接建立、建表、P0 到 P1 的窗口校验或 SQLite 发布。V05 的持续写入、DDL 和轮转注入需另测。

<a id="scan-results"></a>

### S91 至 S100 验证记录

- S91、S92、S94、S95、S97 由 [BinlogScannerTest](tests/Unit/BinlogScannerTest.php) 构造组内中断、组尾替换、真假终点、长度截断、标识冲突和两次读取不一致。额外验证混合 QUERY 之后仍能找到真实组尾，且不预读下一组。带标签文件头由 [SeekTest](tests/Unit/SeekTest.php) 验证，8.4 上 [XaTest](tests/Integration/XaTest.php) 以大写标识定位真实带标签的组。
- S93 在 [ContinuityTest](tests/Unit/ContinuityTest.php) 中用同一份无 STOP 轮转样本对照新旧清单。S96 在 [SubscribeTest](tests/Integration/SubscribeTest.php) 中使用真实复制流和人工替换的本地摘要，分别得到 INVALID_POSITION 与 HISTORY_MISMATCH。未在扫描途中主动重建源端日志或强杀 MySQL。
- S99 在 [SeekTest](tests/Unit/SeekTest.php) 以同名目录阻止删除，验证提交结果、释放锁、保留登记及重试。S100 在 [SqlTest](tests/Unit/SqlTest.php) 核对低精度浮点、非有限值、JSON、空间列、空成员、负时间及多目标 DDL。
- S98 使用 [ScanTest](tests/Workload/ScanTest.php)。每个实例对同一范围执行四次读取，每种模式均为 **4,352 个物理事件、33,743,104 字节**，同实例的终点文件和历史摘要一致。每版 1 项、16,396 次断言通过，单列统计。

| MySQL | HEADER 毫秒 | GTID 毫秒 | SCHEMA 毫秒 | FULL 毫秒 | 各模式 PHP 峰值 |
|---|---:|---:|---:|---:|---:|
| 8.0.46 | 194.6 | 183.6 | 187.8 | 193.7 | 12 MiB |
| 8.4.13 | 193.1 | 202.3 | 205.6 | 211.0 | 12 MiB |

每种模式各测一次，计时含连接、前缀校验和扫描中的断言。统计字节排除复制连接的模拟轮转及起始格式描述。此样本用于检验一致性，不能推算大文件定位的提速比例。

早期提交的字段验证、启动采样、故障和规模测试已归档到[历史验证记录](docs/verification-history.md)。

<a id="capacity"></a>

## 5. 下一轮规模和故障验证

以下给出测量方法，已执行的范围和结果单列于验证记录。每组固定 MySQL 版本、GTID、元数据、校验方式、TLS、网络压缩和 SQLite 所在磁盘。记录实际字节数、每组重复次数、机器配置和回调工作量。先核对行、事务、表结构与位点，再比较延迟和容量。

| 编号 | 数据量和操作 | 必须满足的结果 | 额外记录 |
|---|---|---|---|
| V01 直接续读 | 同一文件内使已确认区间分别接近 1、128、1,024 MiB，测量期间不轮转 | 每组从持久化位置发起请求，起点前物理日志读取量为 0，标记事务只交付一次 | 请求文件和位置、复制命令次数、分区间读取字节数、网络流量、首笔回调延迟 |
| V02 普通大事务 | 固定 10 万行、每行 128 字节载荷，分别拆成 1、100、1,000 笔等量事务 | 三组主键集合和值相同，回调数分别为 1、100、1,000。中断后只能从完整边界重读 | 单笔组装内存峰值、临时文件峰值字节数、回调时长、SQLite 确认延迟 |
| V03 XA 积压 | 分别准备 1、32、256 个分支，每支 100 行。穿插 1 笔普通事务后重启。偶数分支回滚，奇数分支逆序提交，编号从 1 开始 | 普通事务先交付，恢复后分别收到 1、16、128 笔 XA 提交及 0、16、128 笔 XA 回滚，每笔均有 100 行。应用过滤回滚后只写入提交行，最后待决数为 0 | 准备段总字节、SQLite 和 WAL 峰值、序列化及恢复内存 |
| V04 本地写入失败 | 分别在大事务写入 `tempDir`、SQLite 写入 PREPARE、确认 DDL 和确认 XA COMMIT 或 XA ROLLBACK 时耗尽空间，释放空间后续读 | 临时文件写入失败抛 `TransactionBufferException`，SQLite 写入失败报 `STORAGE_ERROR`。均不推进失败事务的位点，不留下部分更新。重开数据库后检查位点、列序、待决数，允许重试尚未确认的回调 | 错误原因、故障前后位点、重试次数 |
| V05 批量采集 | 分别采集 100、1,000、5,000 张表，核对 S107 查询和连接数。采集期间持续写入带递增 id 的行。另分两轮在确认的 P0 与 P1 之间分别注入 1 条 ALTER、1 次轮转 | 字典查询数与表数无关，无逐表查询和辅助连接。仅普通 DML 时不漏掉 P0 之后的行。含 DDL 或轮转时不发布新快照。若无法证明注入在窗口内则本次无效 | P0、P1、注入位置、首笔回调、各类查询数、连接数和采集耗时 |
| [V06 特殊 Binlog 事件兼容性](#special-event-workload) | 隔离的三节点单主 MGR 集群，100 张表，分别测试普通写入、成员重新加入和并发 DDL | 按 S186 至 S191 对照实际事件、回调与确认位置，失败保留原状态 | 版本、源 UUID、P0、P1、事务边界、特殊事件类型及首个拒绝位置 |
| V07 行解码 | 同一笔 10 万行，按 100、1,000、10,000 个 WRITE_ROWS 事件拆分，主键为 1 至 100000 | 各交付一次，校验所有行的顺序与值。严格模式按事件检查列集合，UPDATE 分别检查两侧，NULL 位图仍逐行处理 | 事件数、耗时、峰值内存，分开记录校验次数的推导与实测 |
| V08 高频确认 | 10 万笔单行事务，复用一个本地写连接。另测 DDL 交替、确认失败及重开 | 默认每次成功仅推进一笔，另按 S120 比较批量模式，旧位点冲突仍报错。无结构更新的 UPDATE 按写连接复用，重开后重新准备 | 成功确认次数、预处理次数、耗时和吞吐，区分本地确认和端到端 |
| V09 宽表与大字段 | 257 列，10 笔各 100 行，交替写入 NULL 和整数。另写一笔末列含 1 MiB 二进制值的事务 | 顺序交付 11 笔、1,001 行，逐列检查名称、值、NULL 和末列字节，最终位点等于最后一个事务结束位置 | 从 RESUME 到确认的耗时、PHP 峰值，记录元数据模式 |

### V01 的计量口径

下表的首次建点和无参重置按默认文件模式计量。同源断点恢复适用于两种模式。GTID 模式建立新基线的额外读取量按 S185、V10 单列。

每个数据量均使用相同的表结构和可识别的标记事务 `id=900001`。在起点建立后追加标记。除专测采集窗口外，采集时暂停写入。`reset()` 前另写 `id=900000`，确认该笔被显式放弃。下表按一次成功尝试统计。C 为持久化的下一读取位置，P0、P1 为采集前后的源端位置。

| 路径 | 预期复制请求 | 起点之前的物理日志读取量 |
|---|---|---:|
| 独立 `initialize(RESUME)`，或独立首次初始化且 P0 = P1 | 0 次 | 0 字节 |
| 已有断点的 AUTO、RESUME 或获准重连 | 每次从 C 请求 1 次 | 0 字节 |
| 流式首次 AUTO 且 P0 = P1 | 从 P0 请求 1 次 | 0 字节 |
| 流式首次 AUTO 且 P0 < P1 | 从 P0 请求 2 次，窗口检查到 P1 结束，正式流从 P0 交付 | 0 字节 |
| 无参 `reset()` 或独立首次初始化，P0 = P1，随后 RESUME 订阅 | 合计从新起点 P0 请求 1 次 | 0 字节 |

记录每次复制命令的参数和实际读到的物理区间。单列起始模拟轮转、补发格式描述、心跳、元数据查询及协议开销。TLS 和 zlib 会影响线上流量。零历史读取量不代表零网络流量，也不承诺固定延迟。显式 GTID 查找、跳转演进、采集窗口和未确认事务重放均单独计量。消费组须各收到一次标记，确认后重启不重发。窗口内并发写入另按 S161、V05 核对。

<a id="special-event-workload"></a>

### V06　特殊 Binlog 事件兼容性

分别在 MySQL 8.0 和 8.4 的同版本三节点单主集群中固定 CDC 所连节点。准备 100 张表，分三轮采集。第一轮只写普通行。第二轮让一个从节点重新加入，在加入前后分别写入 `id=101` 和 `id=102`。第三轮另在窗口内执行一次 ALTER。由测试环境记录成员变化，CDC 账号沿用原权限。

保存客户端实际收到的事件类型、GTID、文件和起止位置，并记录回调顺序和重开 SQLite 后的状态。以 [MySQL 8.0 的视图变更机制](https://dev.mysql.com/doc/refman/8.0/en/group-replication-view-changes.html)为采样参考。[全部成员均为 8.3 或以上版本时](https://dev.mysql.com/doc/relnotes/mysql/8.4/en/news-8-3-0.html)，新成员加入不再为此写入视图变更事件。8.4 组按实际流对账。采样结果区分已观察、未观察和被其他条件中断。窗口外发生的变更、构造流回放和真实窗口内验证分别记录。

<a id="failover-workload"></a>

### V10　GTID 建点、单路消费与换源（规模验证）

在隔离的 MySQL 8.0、8.4 单主复制拓扑中各准备 A、B、C 三节点，记录实际复制参数、节点 UUID 和 GTID 集合。8.4 另含标签。正常写入 10 万笔，在 1,000 笔预热后及批量未刷新时分别断开 A。分别构造 B 已追平、落后、日志已清理、VIP 改指和 B 有待决 XA 终态的独立样本。由外部完成旧主隔离和拓扑切换。

先按 S181、S185 用现有权限验证建点。在 V01 的各档文件大小下分别记录窗口检查、集合重建、正式流和重连的请求区间、物理字节、线上流量与耗时。用独立日志解析结果核对 D0，确认 S165 的并发写入未被提前确认。损坏及进程中断样本按 S183、S184 单独验证。

核对 S167 至 S180，记录各节点连接时间线、复制命令参数、D 和 E、P 的区间数量及字节数、首次交付延迟、重复标识、漏交标识和 SQLite 写入量。按原始 GTID 对账，已确认组重复数为 0，应交付组漏交数为 0，未确认重放单列。正常阶段备用节点访问数为 0。拒绝样本核对错误及原断点。该实验与 [V06 的特殊事件验证](#special-event-workload)分开记录。

<a id="compatibility-cli"></a>

### 兼容性验证入口

仅连接 `127.0.0.1` 的隔离 MySQL 实例，使用预先创建的 `cdc_test` 库。测试用 root 创建、修改及删除随机命名的测试表。通过环境变量传入 `CDC_TEST_PORT` 和 `CDC_TEST_PASSWORD`。不要连接业务实例。真实工具需要设置可执行文件的绝对路径，缺失时 PHPUnit 会单独报告跳过。

```bash
vendor/bin/phpunit --testsuite compatibility --group charset
vendor/bin/phpunit --testsuite compatibility --group online-ddl --display-skipped

# 含真实在线改表。gh-ost 直接在隔离主库运行，完成交换后删除旧测试表。
CDC_TEST_GHOST=/path/to/gh-ost CDC_TEST_PT_OSC=/path/to/pt-online-schema-change \
  vendor/bin/phpunit --testsuite compatibility --display-skipped

# 验证扩展事件及文件跳转。ZSTD 用例要求启用增量解压扩展。
vendor/bin/phpunit tests/Integration/HistoryTest.php \
  --filter 'SeekToPosition|CompressedPosition|PartialJson' --display-skipped
```

[字符集用例](tests/Compatibility/CharsetTest.php)比较原始值、ENUM 成员和重启后的列定义。[在线 DDL 用例](tests/Compatibility/OnlineDdlTest.php)分别验证全表、精确订阅和两个真实工具。工具需能连接上述实例。使用容器包装脚本时保留凭证环境并将测试端口映射到同一实例。只验证自己的 DDL 演进时，可通过 `SchemaRepository::fromCheckpoint($cdc->getCheckpoint())` 复制已有结构，在副本上调用 `apply()` 和 `getTable()`，该检查不验证实际事件字节和恢复流程。

### 集中验证入口

先审查状态转换和失败路径。方案稳定或需要规模验证时再运行以下命令。常规套件不包含独立 Docker 和回放目录。V01 至 V10 需要各自的测试准备。以下命令仅覆盖现有用例，新增的目标行为需补齐对应断言并单独记录结果。

```sh
# 离线解析、事务边界和 SQLite
vendor/bin/phpunit --testsuite unit
vendor/bin/phpunit --testsuite unit --filter 'Canal/|Maxwell/'

# V07、V08。本地构造 10 万行，使用临时 SQLite
php -d memory_limit=384M vendor/bin/phpunit tests/Workload/RowStreamTest.php
# 只复现 S120 的 10 万笔单行对照
php -d memory_limit=384M vendor/bin/phpunit tests/Workload/RowStreamTest.php --filter 'testRowStream.*#3'

# S47 至 S49。强制低精度配置复查字段和 XA
php -d serialize_precision=6 -d precision=5 vendor/bin/phpunit --testsuite unit \
  --filter 'FieldBoundaryTest|UpstreamFieldTest|FloatPrecisionTest|RowDecoderTest|BinaryJsonTest|XaTest|BinaryMemberTest'

# 独立创建、重置、重启和销毁测试容器，不使用外部 CDC_TEST_PORT
vendor/bin/phpunit tests/Docker/RecoveryTest.php
# 只验证断线重连及恢复，测试自行创建和销毁 MySQL 8.0、8.4 容器
vendor/bin/phpunit tests/Docker/RecoveryTest.php --filter LiveReconnect

# 预设 CDC_TEST_PORT、CDC_TEST_PASSWORD，需要验证 CA 时另设 CDC_TEST_CA_FILE
vendor/bin/phpunit --testsuite integration
php -d serialize_precision=6 -d precision=5 vendor/bin/phpunit --testsuite integration \
  --filter 'RowDecoderTest|MixedFieldsAcross|testMaxwell'
vendor/bin/phpunit tests/Workload/ReplayTest.php
vendor/bin/phpunit tests/Workload/FieldVolumeTest.php

# S168、S173 至 S175、S179、S181。另设 CDC_REPLICA_PORT 指向同源隔离副本，
# 空闲换源用例要求副本追平后两端 GTID 集合相等。独立建库产生的副本本地 GTID 也会影响该条件。
# CDC_SUBSCRIBER_USER 和 CDC_SUBSCRIBER_PASSWORD 指定受限读账号
vendor/bin/phpunit tests/Integration/GtidFailoverTest.php

# V06。独立三节点单主组复制集群，CDC_TEST_PORT 是主节点，
# CDC_MGR_MEMBER_PORT 是允许测试离组再加入的从节点
vendor/bin/phpunit tests/Docker/GroupReplicationTest.php

# V05 结构读取对照，使用单独的临时库，最多创建 5,000 张表
php -d memory_limit=512M vendor/bin/phpunit tests/Workload/SnapshotTest.php

# 单独复现 S01、S03、S05、S11 或 S13
vendor/bin/phpunit tests/Integration/HistoryTest.php
vendor/bin/phpunit tests/Integration/XaTest.php --filter testPartialXaImagesAreCheckedAtPrepareAndAfterRestart
```

真实写入用例只连接本机隔离实例，使用测试库 `cdc_test`。需要测试账号具备建删库表、读取复制流、轮转日志及检查 XA 等权限。集成用例还会校验协议压缩、制造锁等待和死锁。未设置端口时集成用例会跳过，不能记为通过。

<a id="open"></a>

## 6. 设计边界

- 时间戳仅用于业务过滤与观测。原始提交时间、当前节点提交时间和事件时间可能缺失或不单调，不提供时间戳跳转。需要定位时由调用者记录明确的 GTID 或文件位置，沿用向前跳转及历史结构、XA 演进规则。
- [物理位置](#final-boundaries)限制单文件内的下一读取偏移。GTID 模式仍须验证物理事件。该限制不等同于事务缓存限额。
- 每实例单库单连接串行消费。调用者负责进程隔离和调度，建议大事务订阅独占常驻进程。SQLite、WAL 和订阅锁使用同一主机支持共享内存和文件锁的本地存储，不支持跨主机网络文件系统。初始化窗口内出现不允许的变更时停止发布，由调用者选择重试时机。
- 开发阶段继续使用 v11 断点及 v7 XA 载荷。正式发布前明确后续格式升级策略。规模和故障验证见[第 5 节](#capacity)。

XA 起点、级联外键与引擎、DDL 操作已列入[三阶段实现](#roadmap)，按对应场景验收。待决载荷大小已纳入 S82。恢复策略已确定为[直接续读](#direct-resume)。[事务分块](#buffers)和[手动回收 SQLite 空间](#vacuum)均已定案。轮转按[单事件确认规则](#lifecycle-cases)处理。组复制期间的特殊事件按 [S186 至 S191](#special-event-cases) 和 [V06](#special-event-workload) 验证，验证进度见[状态表](#verification)。

### 已确定的支持边界

- [GTID Set 与主备切换](#failover)已实现，默认关闭。多库由应用创建独立实例，组件不协调多库共享复制流。
- [历史结构与主键](#schema-contract)和[显式定位列](#locator)已实现。各引擎的二级索引算法转换、外键索引来源和唯一键自动选择均退出支持范围。
- DDL 验收以[解析器的职责边界](#ddl-scope)为准。非法混合 EXCHANGE PARTITION 不列为兼容性缺陷。
- 版本注释沿用[词法用例](tests/Unit/Schema/LexerTest.php)。`/*!080034 INVISIBLE */` 在 8.0.46 留下 `4 INVISIBLE`，在 8.4.13 留下 `INVISIBLE`。不将 MODIFY 一概列为非法名称，也不为未经源端执行的重复改列语句扩展通用校验器。
- 非正读取超时由 mysqli 的 Deadline 拒绝，不能将无效超时解释为关闭心跳。

后续变更保留场景编号。先在本文件写明新的预期和反例，再把决定落到 [设计说明](design.md)、实现和 PHPUnit 用例中。实测记录注明提交或工作区版本，避免把旧结果沿用到新方案。
