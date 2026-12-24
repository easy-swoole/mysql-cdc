# MySQL CDC 设计说明

**开发草案**　[验收场景和待决问题](RFC.md) · [入口](src/MysqlCdc.php) · [配置](src/Config.php) · [订阅回调](#subscription-callbacks) · [特殊 Binlog 事件](#special-events) · [直接续读](#direct-resume) · [断点合并](#checkpoint-tracker) · [重连](#reconnect) · [阶段一](#phase1) · [阶段二](#sql-design) · [阶段三](#phase3) · [表匹配、文件跳转与扩展事件](#extended-design) · [GTID Set 与主备切换](#failover)

> **当前断点格式为 v10，待决 XA 载荷为 v6。** [链式注册回调](RFC.md#subscription-callbacks)、单源续读和按 GTID 集合换源均已接入。见 [v10 验证记录](RFC.md#key-part-results)。

一次订阅对应一个数据库、一个本地 SQLite 文件和一条活跃复制流。[第 9 节](#failover)说明如何用同一份订阅状态依次连接可信的复制节点。目标是在停机期间发生多次改表、日志轮转或 XA 分支交错时，仍按每笔事务发生时的字段含义交付数据。

**恢复的基本要求**是从上一次本地提交继续时，能解释下一条日志，也能完成所有已经读过但尚未结束的 XA 分支。为此，位点、有序表结构和待决 XA 必须一起恢复。

调用契约见 [RFC 第 1 节](RFC.md#scope)。调用方负责配置类型和备用地址结构，组件负责协议范围和订阅互斥。组件不推测调用意图，不为错误顺序补做操作，也不为内部类的任意组合维护兼容行为。数据完整性检查覆盖实际的源端事件和本地恢复状态。

### 三阶段设计总览

| 阶段 | 变化落点 | 保持不变 |
|---|---|---|
| [一　启动与恢复](#phase1) | SnapshotBuilder 采集结构，SubscriptionSession 处理缺失 XA，订阅层检查级联外键 | 正常回调语义、完整的准备段、位点与结构一致性 |
| [二　事件输出](#sql-design) | Transaction 按需逆向，Event 生成 SQL 并提供 [DDL 操作](#ddl-operations) | 交付顺序、事务状态和确认协议 |
| [三　GTID 定位](#phase3) | 管理入口选择历史演进或重新采集，验证成功后发布完整恢复状态 | 正常订阅仍以文件和位置续读，不在回调内跳转 |

现有文件模式的恢复状态由下一读取位置、该位置的结构、仍在等待终态的 XA 三部分组成。`Checkpoint` 对象描述前两部分，待决记录由同一个 SQLite 文件保存。仅复制 `Checkpoint` 对象无法恢复跨起点的准备段。所有阶段沿用现有订阅锁及 SQLite 事务，不引入常驻辅助连接。完整的操作矩阵见 [RFC 三阶段实现](RFC.md#roadmap)。

## 1. 从复制流到业务回调

```mermaid
flowchart TD
    A["MysqlCdc 持有订阅锁"] -->|subscribe| R["SubscriptionRunner 选择本次连接地址"]
    R --> B["Bootstrap 建立或恢复断点"]
    A -->|events 或 rows| B
    B --> C["ReplicationConnection 发起复制请求"]
    C --> D["EventDecoder 解码物理事件"]
    D --> P["BinlogHistory 验证位置与轮转"]
    P --> E{"读取入口"}
    E -->|events| F["实例级 Binlog Event"]
    E -->|subscribe| L["SubscriptionSession 检查物理限额、组头和轮转边界"]
    E -->|rows| X["TransactionPayload 按需展开"]
    L --> X
    X --> G["SchemaDecoder 应用 DDL 并映射行"]
    G -->|rows| H["逐行返回 NamedRow"]
    G -->|subscribe| I["TransactionAssembler 识别事务边界"]
    I --> J["SubscriptionSession 串行交付"]
    J --> T["CheckpointTracker 按策略合并完整边界"]
    T --> K["CheckpointStore 原子保存恢复状态"]
```

| 入口 | 使用者得到什么 | 何时更新 SQLite |
|---|---|---|
| `initialize()` | 经校验的起点和对应结构，返回后释放锁 | 首次采集成功后 |
| `reset()` | 独立采集并返回新断点，释放锁 | 新起点验证成功后原子重建订阅 |
| `clear()` | 仅清空本地订阅 | 在同一事务内移除四张 CDC 表 |
| [`vacuum()`](#vacuum) | 手动回收 SQLite 空闲页 | 仅显式调用时整理已有文件，保留逻辑状态 |
| `events()` | 实例级原始事件，含其他库、控制事件及校验码 | 可建立起点，迭代不确认进度 |
| `rows()` | 订阅库的具名行，可能来自最终回滚的事务 | 同上，DDL 仅在本次迭代内演进 |
| [`setOnTransaction($consume)->subscribe()`](#subscription-callbacks) | 按结束段顺序交付的 `Transaction`，内含有序业务 `Event` | 普通事务按策略刷新，DDL、XA 和已验证的轮转立即确认 |

[协议适配层](src/Protocol/ReplicationConnection.php) 复用 mysqli 的连接、认证、TLS、网络压缩和报文读取。CDC 自己负责复制命令、校验码、事件解析、事务和恢复。采集连接只在启动阶段使用，日常应用 DDL 无需额外的 MySQL 连接。

四个启动入口共享 AUTO 和 RESUME。重置只通过独立的管理方法执行。`stop()` 仅向当前 `subscribe()` 会话发出停止请求。原始事件和具名行由调用方结束迭代并释放生成器。各入口的起点和副作用见 [RFC 启动与清空](RFC.md#startup)。

### 模块职责

启动、换源和原子提交的详细流程见[内部职责和状态传递](#refactoring)。

| 模块 | 职责和状态 |
|---|---|
| MysqlCdc | 管理锁、会话和公开入口，保存实例的回调注册并在订阅开始时固定本次回调 |
| Bootstrap、[SourceInspector](src/Runtime/SourceInspector.php) | 前者选择采集或恢复，后者检查源端身份、日志和候选资格 |
| SnapshotBuilder、SchemaSnapshotReader、SchemaVerifier | 按顺序固定采集窗口、读取字典及索引、验证结构适用范围和窗口内事件 |
| [SubscriptionRunner](src/Runtime/SubscriptionRunner.php) | 管理一次订阅内各轮尝试的启动模式、候选选择、停止和重连 |
| ReplicationConnection、EventDecoder | 前者管理复制报文，后者按文件校验并解码物理事件 |
| BinlogHistory | 维护文件、已读位置、轮转证据，向三个入口提供连续事件 |
| QueryClassifier、DdlParser | 分类器识别控制、XA、运维和对象类别。解析器只处理结构语法 |
| DdlScope、SubscriptionSchema、SchemaRepository | 依次负责范围裁剪、原语句归属与订阅检查、结构演进与有序变化 |
| SchemaDecoder | 按源版本应用 DDL，委托 StatementContext 管理表映射并解码具名行 |
| TransactionAssembler | 按事务阶段组装有序事件，同时记录 DDL 引用 |
| SubscriptionSession | 管理本轮停止请求、交付与缺失 XA 决策 |
| TransportFailure、SubscriptionRetry | 前者识别源端传输错误和阶段，后者登记故障并调用断线决策 |
| SubscriptionMonitor | 维护连接和处理阶段、活动时间、重连次数与对外可见的进度快照 |
| CheckpointTracker | 管理处理进度、已落盘位置、确认批次与刷新时机 |
| CheckpointStore | 统一提交本地事务。SchemaStore、XaStore 和 SeekWorkspace 使用同一连接处理结构、待决分支和跳转 |

Schema 不依赖复制连接、SQLite 或业务回调。存储层消费结构变更结果，不重新解析 SQL。同一份状态由一个模块维护，读取位置由历史跟踪持有，处理完成和已落盘的位置由断点跟踪器持有。

### 并发边界

**一个 MysqlCdc 对应一个库。** 多库由调用者分别创建配置和实例，使用不同 serverId 与 sqlitePath。每个实例独立拉流、加锁、维护结构与 XA、重连及确认。允许共用 tempDir。代价是重复传输日志，跨库事务分别交付，无跨实例顺序或原子确认。

[MysqlCdc](src/MysqlCdc.php) 在可能切换协程前标记实例占用。[SubscriptionLock](src/Storage/SubscriptionLock.php) 在规范化后的 SQLite 路径旁打开 `.lock` 文件，以非阻塞排他锁协调不同实例和本机进程。锁覆盖启动、消费、业务回调和确认。锁竞争抛出 `SubscriptionLockedException`。

- 生成器从开始迭代到结束或释放期间持锁。进程退出且文件句柄全部关闭后可重新取得锁。残留的锁文件可以复用，运行中不能删除。
- `getCheckpoint()` 和 `getPendingXaTransactions()` 可只读查询已落盘状态。分别调用时可能跨过一次提交。
- 每个复制客户端使用独立的非零 `serverId`，且不能等于源端 ID。不同订阅用不同路径。该锁仅协调共享本地锁文件的消费者，不提供跨主机选主。

## 2. 启动和恢复

下图说明默认文件模式的首次建点和同源恢复。`reset` 指无参重置。GTID 模式在初始快照发布前还需[重建起始集合](#gtid-baseline)。指定 GTID 的重置见第 8.3 节。

```mermaid
flowchart TD
    A{"入口"} -->|reset| B["采集前取得 P0"]
    A -->|clear| L["本地事务移除 CDC 表后返回"]
    A -->|vacuum| V["持锁整理已有 SQLite 文件后返回"]
    A -->|初始化或消费| C{"本地断点"}
    C -->|无且 AUTO| B
    C -->|无且 RESUME| N["NOT_FOUND"]
    C -->|损坏或版本不兼容| X["停止，保留本地状态"]
    C -->|当前格式且结构有效| D["核对源、库名、大小写模式<br/>文件及位置"]
    B --> E["按配置检查级联外键<br/>读取元数据后取得 P1"]
    E --> F{"同一文件且位点未回退？"}
    F -->|否| X
    F -->|是| Q{"P0 等于 P1？"}
    Q -->|是| G["原子保存 P0 和初始结构"]
    Q -->|否| T["从 P0 扫描到 P1，检查采集窗口"]
    T -->|安全| G
    T -->|失败| X
    D -->|不一致| X
    D -->|一致| I["加载断点 C 对应的结构和待决 XA 状态"]
    G -->|写入失败| X
    G -->|成功| J{"需要消费？"}
    I --> J
    J -->|否| K["返回断点并释放锁"]
    J -->|是| M["从 C 或新建的 P0 直接请求复制流"]
    M --> O["处理起始控制包，逐事件检查位置和 CRC"]
```

### 一次启动只解析一次快照

[CheckpointStore](src/Storage/CheckpointStore.php) 读取或准备发布断点时构建 [SchemaRepository](src/Schema/SchemaRepository.php)。[启动快照](src/StartupSnapshot.php)把位点与这份已验证的结构一起传递给解码器。每次重放独立复制库表映射，复用不可变的表和列对象。失败重试不会沿用上一次尚未确认的 DDL。对外仍返回只读的 `Checkpoint`。独立查询与下一次订阅各自读取当时的已提交状态，不在会话间缓存结构。

### 为什么保存 P0

[SnapshotBuilder](src/Runtime/SnapshotBuilder.php) 在读表结构前后各采样一次。采集连接克隆调用方配置，固定使用 utf8mb4，并设置会话引号和转义规则。由 [SchemaSnapshotReader](src/Runtime/SchemaSnapshotReader.php) 在主连接读取字典，并在同一采集窗口内用 `SHOW CREATE TABLE` 取得列序、类型、字符集、生成列、索引顺序、引擎与库表排序规则。

若 P0 至 P1 只有可识别的普通 ROW 事务，窗口内表结构未改变。保存 P0 可以交付采集期间的写入。保存 P1 会漏掉这些写入。SchemaVerifier 使用 [BinlogHistory](src/Binlog/BinlogHistory.php) 检查物理连续性，对整个实例的窗口做保守判断，遇到 DDL、XA、未知事件、跨文件或回退就停止此次采集。失败后需重新尝试。

首次采集、`reset()` 和 `syncSchema()` 按 `setCheckCascadingForeignKeys(true)` 检查目标库已有的 CASCADE、SET NULL 外键。该开关默认关闭，开启后也检查运行中新增的约束。组件不合成源端没有记录的级联行。启动时不查询实例的待决 XA，独立结束段按[缺失决策](#phase1)处理。

<a id="special-events"></a>

### 特殊 Binlog 事件的结构检查

组复制兼容性按事件验证。CDC 只使用当前节点的复制流，不增加集群配置、成员查询或额外权限。视图变化描述成员关系，不能据此推断复制连接已经换源。每条采集连接和扫描连接仍须核对实际源 UUID。换源沿用[第 9 节](#failover)的独立准入流程。

**实现位置**　当前 [SchemaVerifier::verifySchema()](src/Runtime/SchemaVerifier.php) 在目标组结束位置 E 至采集起点 P0 之间检查结构适用性，在 P0 至 P1 之间检查采集窗口。两个区间在同一遍 SCHEMA 扫描中通过 [ViewChangeGroup](src/Binlog/Transaction/ViewChangeGroup.php) 识别完整的独立视图变更组，保留各区间原有的 DDL、XA 和轮转规则。无需解码行值或开启额外复制流。

```mermaid
flowchart TD
    A["核对源身份、物理位置、事件长度和适用的 CRC"] --> B{"校验通过？"}
    B -->|否| X["放弃本次采集，保留旧状态"]
    B -->|是| C{"事件及所在组"}
    C -->|VIEW_CHANGE| V{"前序匹配且后续紧接 COMMIT？"}
    V -->|否| X
    V -->|是| N["检查下一事件或区间终点"]
    C -->|TRANSACTION_CONTEXT| T{"格式和位置已有真实样本验证？"}
    T -->|否| X
    T -->|是| R["继续按所在区间规则检查所属事务"]
    C -->|IGNORABLE 或未知类型| X
    C -->|其他事件| R
    R -->|不安全| X
    R -->|通过| N
    N --> F{"到达区间终点？"}
    F -->|否| A
    F -->|是| E{"无待验证的特殊事件组？"}
    E -->|否| X
    E -->|是| S["返回调用入口，沿用原发布条件"]
```

- **视图变更。** 以 [MySQL 8.0 的独立事务结构](https://github.com/mysql/mysql-server/blob/8.0/plugin/group_replication/src/handlers/certification_handler.cc#L648-L655)为首个验收样本，按物理顺序识别 `GTID → BEGIN → VIEW_CHANGE → COMMIT`。记录当前组起点和阶段，复用 QUERY 控制语句分类并检查错误码。仅在前序匹配、组内只有一次视图变更且收到匹配的提交后放行。不能跨 P0 或 P1 拼组。夹入业务事件、另一 GTID、意外组尾或缺少提交时拒绝。等待 COMMIT 时仍逐事件核对位置、长度和校验码。心跳不参与组边界判断。
- **事务上下文。** 取得客户端实际接收的 `TRANSACTION_CONTEXT` 样本后才支持已验证的格式和位置。上下文本身不结束事务，不跳过后续 QUERY、行事件或事务边界。未验证的上下文、`IGNORABLE` 和未知类型仍拒绝通过结构检查。
- **发布与消费。** 结构检查只返回是否安全。首次建点和无参重置仍发布 P0，指定 GTID 重置仍发布 E，`syncSchema()` 保留 C 及其待决 XA。正式订阅在视图变更组提交时沿用[空事务确认策略](#checkpoint-tracker)，不产生业务回调或结构变化。未刷新时断线从已持久化位置重读。启用 GTID Set 后，完整组按其真实 GTID 纳入集合，单条控制事件不能独立推进位点或集合。

结构检查与 [SchemaDecoder](src/Binlog/SchemaDecoder.php) 的正式消费各自保留原有职责。现有运行时能识别控制事件，不据此扩大结构检查的放行范围。验证见 [S186 至 S191](RFC.md#special-event-cases) 和 [V06](RFC.md#special-event-workload)。

<a id="direct-resume"></a>

### 从已确认位置直接续读

下述物理位点规则适用于默认文件模式及同一节点恢复。跨节点时，须重新建立[目标文件中的物理边界](#gtid-handoff)。

恢复依赖源端保留从断点开始的同一条日志历史。设 SQLite 最后成功提交的断点为 C，包含文件名和下一读取位置。C 已在完整确认边界上，无需再加 1。已有断点时，启动和断线重连共用以下规则，验收见 [S28](RFC.md#direct-cases) 和 [V01](RFC.md#capacity)。

1. **读取本地状态**　CheckpointStore 检查版本和结构，从同一已提交状态取得 C、C 对应的历史结构和待决 XA 引用。`getCheckpoint()` 只读本地。重连时丢弃未确认的内存进度。
2. **检查源端**　SourceInspector 核对源 UUID、订阅库和大小写模式。检查清单中包含该文件，且 `4 ≤ C.position ≤ 文件大小`。缺文件报 `BINLOG_PURGED`，越界报 `INVALID_POSITION`。允许目标库已删除，由后续日志还原 DROP 和重建顺序。独立 `initialize(RESUME)` 到此返回，范围检查无法证明事件边界。
3. **打开复制流**　ReplicationConnection 以 `COM_BINLOG_DUMP(C.file, C.position)` 请求数据。比如 C 为 `binlog.000123:943718400`，请求位置就是 `943718400`。位于文件末尾时允许等待新事件或轮转。即使已经读过 900 MiB，也不为恢复下载这段历史。
4. **验证后交付**　BinlogHistory 以 C 为初始物理边界。处理起始控制包后，从第一条物理事件开始检查长度、位置、适用的 CRC32 及轮转依据。源端拒绝请求或检测失败时保留最后确认状态，禁止自动改用最新位置。仅可重试的传输错误进入[重连决策](#reconnect)。

**状态与成本**　移除 `cdc_checkpoint.history_digest`、`Checkpoint::$historyDigest` 和逐事件的链式 SHA-256 计算。普通恢复不扫描 `[4, C.position)`，不提供完整摘要开关或头尾抽样。读取本地结构和源端清单仍有成本。事件 CRC32、临时文件块、XA 块和分支的完整性校验各自保留。`HISTORY_MISMATCH` 仍用于实际读到的断档、重叠、回退、无依据轮转或有限区间提前结束。

**维护边界**　SQLite 只维护当前断点及其恢复所需的表结构、待决 XA 等状态。确认新进度时原子更新这些状态，不另存历次断点。SQLite 文件的备份、迁移和归档由调用方负责。

停机期间正常写入 binlog 的人工 DDL 与业务 DDL 同样按序演进。若运维恢复备份、重置或替换日志、绕过 binlog 改表，旧 UUID、同名文件和合法偏移可能全部复用。组件无法据此认定两段历史一致，也无法判断下游已补到哪里。维护方须在恢复前对齐源端、下游、起点结构与待决 XA，按 [RFC 的维护约定](RFC.md#direct-resume) 选择操作。

### 有限扫描与复制心跳

[ReplicationConnection](src/Protocol/ReplicationConnection.php) 使用复制心跳。请求间隔为 `min(timeout / 2, 上限)` 秒，`subscribe()` 逐笔确认时上限 1 秒，业务合并时取刷新间隔并限制在 0.1 到 1 秒之间，`events()` 和 `rows()` 上限 30 秒。以默认 15 秒读超时为例，分别请求 1 秒和 7.5 秒。调度和网络延迟会影响实际到达时间。订阅的网络读取超时可交给[重连决策](#reconnect)，默认仍向上传播。

- 追平日志后，心跳可唤醒停止检查和已处理事务的到期刷新。没有待刷新的事务时不写 SQLite。心跳自身不触发业务回调，也不能结束事务。
- 历史扫描与实时跟踪统一排除 `HEARTBEAT`、`HEARTBEAT_V2`。在检查物理事件位置之前识别心跳，同步排除在复制层的扫描进度计算之外。不能把心跳报告的位置当作已验证字节，也不能让心跳掩盖真实事件断档。
- 只在有固定终点的扫描中记录最后一次物理进展时间。连续收到心跳却没有读到目标位置时，在心跳到达时检查距上一次物理进展的时间。达到配置的读取超时后抛出 `RuntimeException`，报告目标位置和最后的物理位置，保留断点。总扫描耗时可以超过一次读取超时。追平后的正常空闲订阅不适用此上限。

心跳到达时才检查无进展时长。若心跳间隔稳定为 H，检测通常发生在 `timeout` 到 `timeout + H` 之间，网络延迟和协程调度可能继续推迟检测。无报文到达时走单次读取超时。两种超时均不推进断点，具体时序见 [S30](RFC.md#heartbeat-cases)。

默认文件模式首次采集若 P0 = P1，直接保存快照。若 P0 < P1，临时连接从 P0 检查 `[P0, P1)`，不缓存其中的事务。GTID 模式在窗口验证通过后再重建 D0。两种模式都先原子保存 P0，流式入口随后从 P0 打开正式流，交付窗口内写入及后续事务。初始写入失败时不启动交付。独立初始化和重置不保留连接。见 [V01](RFC.md#capacity) 和 [V10](RFC.md#failover-workload)。

字典按库批量读取列和索引。对有索引的表保留 SHOW CREATE TABLE，保证声明次序和显式算法可恢复。[V05 历史采样](docs/verification-history.md) 的查询次数随有索引的表数线性增加。大库的逐表查询采用[有限并发](#header-search)，详见[串行与并发采集对照](RFC.md#header-results)。

<a id="subscription-callbacks"></a>

### 订阅回调的注册与生效时间

[公开签名和示例](RFC.md#subscription-callbacks) · [验收 S192 至 S197](RFC.md#subscription-callback-cases)

**实例注册。** [MysqlCdc](src/MysqlCdc.php) 分别保存事务处理、缺失 XA 决策和断线决策。三个 setter 接收 callable，内部使用 `Closure::fromCallable()` 统一保存，返回 `$this`，声明返回类型 `static`。每种回调只有一个位置，后一次设置覆盖前一次。`setOnMissingXa(null)` 和 `setOnDisconnect(null)` 清除对应注册。回调不进入 Config 或 SQLite，不引入监听器列表或事件分发器。

**一次订阅。** `subscribe(StartupMode $mode = StartupMode::AUTO): void` 进入时先检查 `setOnTransaction()` 是否已注册。缺失则抛 `LogicException`，不取锁、不打开存储或连接、不进入重连决策。随后在首次可能让出协程前复制配置，并把三个回调引用和配置保存在本次订阅的 [SubscriptionOptions](src/Runtime/SubscriptionOptions.php) 中。固定的是回调选择，闭包引用的业务对象仍可自行更新状态。

| 调用位置 | 使用的回调 | 生命周期 |
|---|---|---|
| `SubscriptionSession::subscribe()` | 本次固定的事务回调、缺失 XA 决策 | 所有重连尝试复用，交付及确认遵循[事务契约](#transaction-status) |
| `SubscriptionRetry::decide()` | 本次固定的断线决策 | 仅源端传输故障可调用。选择其他候选时也沿用同一决策 |
| `Seek::run()` | 只使用本次跳转显式传入的缺失 XA 决策 | 仅该次跳转有效。跳转入口不接收业务回调，不读取或覆盖实例注册 |
| 管理操作及只读入口 | 不使用订阅回调 | 复用启动和扫描逻辑，错误直接交给调用方 |

**下一次订阅。** 运行中调用 setter 只改实例上的注册。正常停止或异常退出时释放本次会话、监控和订阅锁，保留最新注册。下一次显式调用重新读取注册并创建独立的重试状态，启动模式取本次参数。开发期不保留旧签名的参数分派。协议解码、SQLite 断点格式和确认时机均不变。

<a id="reconnect"></a>

### 订阅生命周期与重连

下图展示默认文件模式。重连只重建连接和会话，保留本次订阅的配置、回调与锁。主备方案在重试时增加[候选选择和 GTID 准入](#failover)。

[公开契约](RFC.md#disconnect) · [验收场景 S121 至 S130](RFC.md#disconnect-cases)

```mermaid
flowchart TD
    P{"已注册事务回调？"} -->|否| X["抛出 LogicException"]
    P -->|是| A["固定配置和三个回调引用，取得订阅锁"]
    A --> B["加载本地断点"]
    B --> C["连接源端，建立或验证断点"]
    C --> D["建立新的解析状态，从已落盘位置续读"]
    D --> E{"本轮结果"}
    E -->|正常停止| F["刷新已处理进度"]
    E -->|源端传输中断| G["丢弃未确认状态并关闭连接"]
    C -->|源端传输中断| G
    G --> H{"持锁调用 onDisconnect"}
    H -->|true 或 RETRY 且未停止| B
    H -->|已请求停止| J["释放订阅锁"]
    H -->|未设置、拒绝或抛异常| I["向外抛出异常"]
    E -->|其他错误| I
    F --> J
    I --> J
```

- 一次 subscribe 占用一次实例标记和文件锁。每次尝试独立创建复制连接、SubscriptionSession、历史跟踪、结构映射、事务组装和 CheckpointTracker。断线时先关闭本轮连接及 SQLite 句柄，回调等待期间继续持锁。stop 在决策前后检查，不强行打断协程等待。没有后台重连任务。
- [TransportFailure](src/Protocol/TransportFailure.php) 负责驱动异常分类。[SubscriptionRetry](src/Runtime/SubscriptionRetry.php) 只在启动访问源库及复制流取包范围内登记可重试故障。启动包装保留 BootstrapException 和 mysqli 前因。底层通用异常只识别已知传输错误和明确的服务端断连。mysqli 的 PacketStream 可能用通用异常和错误码 0 表示连接关闭，因此按驱动生成的 I/O 操作前缀识别，升级驱动时需复测。对端发送合法 EOF 时，常驻复制流抛出 `ReplicationEndedException`，有限扫描允许在目标处正常结束，未到目标即结束按历史不连续处理。未知响应直接报错。认证、证书、协议、解码、历史、存储和用户回调失败不重试。网络中断不执行尾部刷新。
- CONNECT 对应连接和握手。INITIALIZE 包括字典查询、源和位点检查与正式复制会话建立。起始格式描述交还订阅层后进入 SUBSCRIBE。同源失败次数只在随后首次收到物理进展或正常心跳时清零。换源时按[首组处理规则](#handoff-payload)清零。起始控制包和仅建立 TCP 都不表示恢复成功。
- 读取到已有快照时立即固定后续模式为 RESUME，首次 AUTO 发布快照后也固定为 RESUME。每轮重新读取 SQLite，保持原 serverId，同源时核对位点后从持久化的 C 重新请求。GTID 模式按[切换准入](#gtid-handoff)处理不同 UUID。若断点丢失按 NOT_FOUND 停止。未完成首次建点时仍使用原启动模式。`events()` 和 `rows()` 不参加重连。

<a id="runtime-design"></a>

### 进度、连接阶段和资源限制

[公开约定](RFC.md#runtime) · [验收 S131 至 S144](RFC.md#runtime-cases) · [事务时间与指标](#metrics-design)

**第一批。** 文件头尚未确认时，CheckpointTracker 仍在旧文件上。心跳检查冻结的旧边界是否到期，不借用新文件名或位置。有限扫描在预期位置之前遇到 EOF 时报告目标和实际位置，不把无法确认的历史自动归为可重试故障。连接阶段由实际 connect 调用标记，单独追踪每个工作连接的异常，不能让并行握手覆盖主连接阶段。服务端连接数耗尽只在建连时重试，查询中断只在常驻续读时重试，明确的会话终止按实际阶段重试。

**第二批。** 运行状态仅在当前订阅中维护。读取时构造独立的只读快照，进度直接取自 CheckpointTracker，不复制表、行事件或事务。断线时舍弃未持久化批次，只保留最近已知的落盘位置。外部 stop 优先显示 STOPPING。心跳、物理事件和完整事务分别记录本地接收或处理时间，不把空闲时长当作复制延迟。

```mermaid
flowchart TD
    A["IDLE"] --> B["CONNECTING"]
    B --> C["INITIALIZING"]
    C --> D["SUBSCRIBING"]
    D --> E["PROCESSING"]
    E --> D
    B --> R["RECONNECTING"]
    C --> R
    D --> R
    R -->|允许重连| B
    R -->|放弃| A
    R -->|请求停止| S["STOPPING"]
    D --> S
    E --> S
    S --> A
```

- `cdc_checkpoint.last_gtid` 随位置、时间原子更新，记录最后完整组的 GTID 或 null。跳转工作库跳过普通事务更新时保留内存中的最后标识，验证通过后随目标前边界统一发布。恢复仅依据原有源身份、文件、位置、结构和待决状态。开发期不迁移旧格式。
- 在事务组装器内按业务事件入列前计数。物理跨度在 SchemaDecoder 分派前由组起点和事件末尾计算，控制包、心跳与文件头不单独建组。两阶段 XA 分开检查，准备段额外保存起始位置，启用限制时先查短头及起止位置，再逐块读取。异常离开订阅或跳转，沿用不补写、不重连规则。单包接收、解码膨胀、序列化副本仍可能占用较大内存。
- 表级过滤和事务分块见[事务缓存](#buffers)。临时文件和 XA 块都按原编码存储。

### 实时连续性

[BinlogHistory](src/Binlog/BinlogHistory.php) 在返回原始事件或送入结构解码前验证实时事件。历史扫描和实时读取共用物理边界检查，普通事件的结束位置应等于已读位置加原始事件长度。实际 ROTATE 和 STOP 也需要验证。断档、重叠或回退时先报 `HISTORY_MISMATCH`，不能把错误事件交给字段映射、事务组装或确认逻辑。详见 [S40、S41](RFC.md#continuity)。

起始模拟轮转用于核对请求的文件和位置。起始格式描述供解码器设置版本和校验方式。请求位置大于 4 时，补发的格式描述不能改变 C。请求位置为 4 时，实际文件的格式描述按物理事件计入一次。模拟轮转和心跳不推进物理边界。格式描述的文件使用标志沿用 CRC 的规范化规则。

### 文件轮转

轮转必须处在事务边界。真实 ROTATE 声明目标文件。源端正常重启可能只留下 STOP，再由复制连接发出模拟轮转。缺少 STOP 时，仅当启动时的日志清单证明旧文件大小等于已读位置且目标是紧邻后继，才接受该模拟跳转。

目标必须从位置 4 开始。等待格式描述及紧随其后的 PREVIOUS_GTIDS，按[文件头策略](#header-search)一次提交新文件及文件头结束位置。保留最近确认的事务时间、表结构和待决 XA。若此前失败，仍需源端保留旧断点文件。参见 [S02、S07、S12](RFC.md#scenarios)。

<a id="phase1"></a>

### 第一阶段　启动、缺失 XA 与结构刷新

**入口。** 保持 `initialize()`、无参数 `reset()`、`clear()` 的状态语义。移除 Config 中的 `setCheckPendingXa()`、对应读取和采集连接的 `XA RECOVER`。只移除启动前对实例全部待决分支的检查，保留采集窗口内对 XA、DDL 和轮转的限制。`events()` 和 `rows()` 不承担终态决策。

**独立结束段。** 订阅使用 [`setOnMissingXa()`](#subscription-callbacks) 注册的决策，专门处理找不到对应准备记录的独立结束段。`SubscriptionSession` 在恢复准备段这一步区分查无记录和载荷损坏。只处理该次读取明确返回的 `XA_NOT_FOUND`，不在整个回调或确认流程外捕获同名异常。普通订阅仍走[原交付流程](#transaction-status)。

```mermaid
flowchart TD
    A["独立 XA COMMIT 或 ROLLBACK"] --> B{"按规范化 XID 恢复"}
    B -->|完整记录，含零行| C["沿用原交付和确认流程"]
    B -->|校验或存储失败| X["停止，保留最后已提交状态"]
    B -->|确实缺失| D{"提供 onMissingXa？"}
    D -->|否| E["XA_NOT_FOUND"]
    D -->|是| F["同步传入原始结束段 Transaction"]
    F -->|未严格返回 true| E
    E --> X
    F -->|异常| X
    F -->|布尔 true| G["连同前序未刷新的事务<br/>仅更新位点"]
    G -->|写入失败| X
    G -->|提交成功| H["继续读取或响应停止请求"]
```

`onMissingXa` 可读取 XID、终态、结束段 GTID（匿名时为 null）、文件和位置。事件列表为空代表准备段不可得，没有证据说明订阅库零行。应用据此决定是否放弃这一段，处理回调本身也可能因确认失败而重试。它与业务回调互斥，同样持订阅锁且不持 SQLite 写事务。业务回调返回 false 仍确认，决策回调返回 false 则停止。

**确认分支。** `CheckpointStore::advance()` 当前会对独立结束段执行 `XaStore::forget()`。显式跳过须走仅更新位点的分支，复用旧位点匹配和事务结束时冻结的边界。不能尝试删除不存在的记录，也不能忽略正常删除失败。无需占位记录、长期忽略名单或源端 XA 操作。语义见 [S61 至 S63](RFC.md#phase1-cases)。

**只刷新结构。** 新增 `syncSchema(): Checkpoint`，与 `reset()` 共用管理入口、采集连接和 `SchemaSnapshotReader`，分别处理发布。

1. 独占订阅锁，按 RESUME 要求读取并验证原断点 C、源身份、订阅库、大小写模式及 C 的文件和位置范围。没有 C 则报 `NOT_FOUND`。
2. 按 P0、结构、P1 的原采集顺序读取，沿用窗口校验、字符集及可选外键检查。源端读取期间不占用本地写事务。P0、P1 仅用于采集验证，均不替代 C。
3. 发布前执行[隐式索引来源检查](#index-lifecycle)。通过后用一个 SQLite 事务核对 C，替换完整表清单、列、索引及库级结构元数据，包括移除新快照中已不存在的表。保留原文件、位置、事件时间和全部待决载荷。准备段内部的历史表定义不随刷新改变。提交成功后返回新快照，失败则回滚。

调用者负责确认 C 之后第一条待解码的行已适用本次采集的结构，并且积压期间无尚需从旧结构演进的变更。采集窗口只能说明 P0 到 P1 之间的稳定性。该入口不遍历积压、不补发 DDL、不修复无法通过校验的断点。若消费停在无法解析的 DDL，刷新不会越过它。例如旧分支准备时使用 `price`，刷新后列名变为 `amount`。旧事件的 `toSql()` 仍写 `price`，需要应用核对目标表或映射列名。参见 [S64、S65](RFC.md#phase1-cases) 和 [S83](RFC.md#review-xa)。

**级联外键。** `IndexParser::references()` 保留真正外键约束上的 ON UPDATE 和 ON DELETE 动作，供 CREATE 定义和 ALTER ADD 共用。在 `SubscriptionSchema` 确定子表属于订阅库后、应用整条语句前，按 `setCheckCascadingForeignKeys(true)` 拒绝 CASCADE 或 SET NULL。一次性检查语句的所有子句。结构仓库不读取订阅配置，独立 DDL 解析仍可表达合法约束。快照侧沿用字典检查。无须构建外键依赖图、查询当前表或合成级联行。

**引擎。** 快照取实际引擎，DDL 优先使用显式 ENGINE，LIKE 继承来源表，普通 ALTER 保留原值。只有无来源且省略 ENGINE 的新表按约定取 InnoDB。该值参与索引推导并随历史表结构持久化。无需用采集连接的会话默认值猜测写入连接的历史配置。参见 [S66 至 S68](RFC.md#phase1-cases)。

## 3. DDL 和历史字段映射

**解析边界。** CDC 消费 MySQL binlog 中的 QUERY 事件。源端负责 SQL 合法性检查，解析器负责提取会影响订阅的对象、列序、类型、索引和事务语义。手工拼接的 `RENAME TO …, EXCHANGE PARTITION …` 等非法组合不要求专门校验。独立调用 `SchemaRepository` 时，解析成功也不能证明 SQL 可在某个 MySQL 版本执行。见 [RFC 输入边界](RFC.md#ddl-scope)。

对真实日志，必须区分“已知不影响订阅”和“无法判断影响”。前者可以跳过业务交付，后者停止消费。即使语句语法合法，也不能跳过损坏的事件、错误码或无法解释的结构变化。

```mermaid
flowchart TD
    A["从启动快照取得独立的库表映射"] --> B{"下一事件"}
    B -->|相关 DDL| C["结合版本、SQL_MODE<br/>和默认库解析语句"]
    C --> D["整条语句成功后更新内存结构<br/>生成 SchemaChange"]
    D --> E["加入当前事务或单独交付 DDL"]
    B -->|TABLE_MAP| F["按库表找到当时结构<br/>绑定 table_id 和列序"]
    F --> G["Layout 校验列数、类型<br/>及可见的可选元数据"]
    G --> H["RowDecoder 按列位图<br/>和 NULL 位图读取值"]
    H --> I["按原始列序生成具名行"]
    E --> J["订阅确认时原子保存<br/>受影响的结构和位点"]
    I --> K["返回具名行或加入事务"]
    C -->|无法确定范围或语义| X["停止，保留已确认结构"]
    G -->|不一致| X
```

[DdlScope](src/Binlog/DdlScope.php) 按实际对象名判定订阅范围。限定库名优先于 QUERY 默认库。确定属于外库的操作可以过滤。跨订阅边界迁表、从外库 LIKE 复制未知结构、涉及本库的非 ASCII DDL 缺少 UTF-8 写入上下文时停止。

[DdlParser](src/Schema/Parser/DdlParser.php) 负责语法，[SchemaRepository](src/Schema/SchemaRepository.php) 在执行每一步操作时记录前后定义。整条成功后一次发布新映射，并按操作顺序返回 `SchemaChange` 列表。连续改名按当时的名称取表。订阅层在过滤之前记录原语句归属，再用返回的变化和库默认排序规则构建事件。分区交换的双方校验仍由订阅层负责。[SchemaDecoder](src/Binlog/SchemaDecoder.php) 把当前表定义绑定到语句使用的 table_id。语句结束及轮转时清除映射，已演进的结构继续保留。独立 DDL 在 QUERY 结束时交付，事务内的 `CREATE TABLE ... SELECT` 等到事务结束才一起确认。

MINIMAL 缺少列名时，列数和类型相同也无法独立证明列序正确。发生 DDL 时，只有回调成功且 SQLite 提交后，新的列序才成为恢复依据。逐笔输入、列值和重试预期见 [RFC 停机改表示例](RFC.md#ddl-examples)。

[Layout](src/Binlog/Field/Layout.php) 在 FULL 提供列名、ENUM 或 SET 成员时额外核对，具名行使用历史定义中的成员。部分字符集转换需要 iconv。稀疏行按原列序号读取，缺列不占键，SQL NULL 保留键。行镜像策略见 [RFC 的支持范围](RFC.md#scope)。

<a id="query-routing"></a>

### QUERY 的分类与事务边界

[QueryClassifier](src/Binlog/QueryClassifier.php) 检查源端错误码并按版本和 SQL_MODE 分类。XA 控制命令携带规范化分支标识，与二进制准备事件共用标识编码。运维类别交给 [SubscriptionSchema](src/Binlog/SubscriptionSchema.php) 按订阅库决定是否忽略。组装器只判断事务阶段。采集窗口对 QUERY 仅复用普通事务控制的识别。[特殊事件的组边界](#special-events)在结构扫描时单独核对。

```mermaid
flowchart TD
    A["读取 QUERY"] --> B{"事件完整且错误码为零？"}
    B -->|否| X["停止，保留已确认状态"]
    B -->|是| C{"结合版本和 SQL_MODE 识别语义"}
    C -->|事务控制| D{"符合当前事务阶段？"}
    D -->|否| X
    D -->|是| E["按控制语句更新状态或结束本段"]
    C -->|DDL| F{"按对象名判定范围"}
    F -->|涉及订阅库且可处理| G["演进结构，生成 DDL 事件"]
    F -->|仅外库| H["不生成业务事件"]
    C -->|已知无影响| H
    C -->|语句形式的数据变更或影响未知| X
    F -->|范围不明或不支持的跨库操作| X
    G --> I["按事务边界决定是否交付和确认"]
    H --> I
```

- **控制语句**由事务组装器判断阶段。保存点操作只在活动事务或尚未 END 的 XA 分支中放行，既不结束事务，也不反向修改已读行。XA END 后继续校验分支标识和下一阶段。
- **已识别的 DDL** 由订阅层解析默认库与显式库名，保留对象类型。外库 `CREATE TABLE … SELECT` 的建表和行可以被过滤，其外围事务仍须读到结束。跨订阅边界的交换按下文停止。
- **已知无影响的语句** 按顶层对象识别，包括视图、存储过程、函数、触发器、事件和空间参考系的定义，以及被源版本条件排除的整条语句。无需执行或解析过程体内的 SQL。独立语句可按空事务确认，普通事务内忽略一条语句不能触发确认。XA 分支中只放行符合当前阶段的 XA 控制和保存点操作。
- **无法确定影响的语句** 在独立 QUERY、普通事务和 XA 中均抛 `BinlogException`。已知但不支持的语句形式 DML 同样停止。错误应包含文件、位置和原因。任何分类都不能绕过当前阶段的限制，例如 XA END 后不得用无关语句替代准备或结束事件。

**运维语句的分类。** 先检查源端错误码，再用与 DDL 相同的词法规则识别顶层语句。业务库允许忽略账号和角色管理、授权与撤权、`SET DEFAULT ROLE`、`ANALYZE TABLE`、`OPTIMIZE TABLE`、`CREATE AGGREGATE FUNCTION` 和 [S35](RFC.md#query-cases) 列出的 FLUSH 子项。`FLUSH TABLE` 和 `FLUSH TABLES` 共用表名列表分支。普通刷新选项单独逐项检查，不能仅凭 SET 或 FLUSH 放行。订阅 `mysql` 系统库时不适用这组规则。`REPAIR TABLE`、临时表、表空间和日志文件组仍停止。忽略的语句沿用空事务和 XA 阶段检查，不直接写断点。

保存点按实际 QUERY 分类。[S38](RFC.md#savepoint-samples) 两版本样本均只保留标准化的 SAVEPOINT，未识别的写法继续停止，避免将局部回滚当作整笔回滚。

| 检查或处理 | `events()` | `rows()` | `subscribe()` |
|---|---|---|---|
| 物理事件连续性 | 是 | 是 | 是 |
| QUERY 分类、XA 命令格式与分支标识 | 否 | 是 | 是 |
| 历史结构演进和具名行 | 否 | 是 | 是 |
| 事务阶段检查、待决 XA 恢复与消费确认 | 否 | 否 | 是 |

例如 `rows()` 遇到无法解析分支标识的 XA QUERY 会停止。判断 XA END 是否匹配当前分支则属于事务组装。首次采集期间仍使用第 2 节更严格的窗口检查。具体输入与预期见 [S35](RFC.md#query-cases)。

`DdlParser::tryParseTokens()` 统一识别表、索引和库 DDL。非目标对象交回 QueryClassifier 分类。目标 DDL 一旦进入语法解析，失败不能退回忽略分支。ENUM、SET 位字面量按字节对齐后与 HEX 共用成员转换，避免依赖机器整数宽度，见 [S46](RFC.md#bit-members)。

### 字段值与成员校验

[Field](src/Binlog/Field/Field.php) 按物理类型读取值，历史定义补充符号、列名和成员。文本列保留源端字节。元数据采集使用 utf8mb4，不会自动转码行内的所有文本。数值精度、时区、二进制填充与 NULL 的具体断言见 [RFC 字段示例](RFC.md#values)。

**浮点精度。** JSON 二进制 DOUBLE 解包后以与区域设置无关、可往返的十进制表示输出。整数形式补 `.0`，负零保留符号，非有限值报错。字符串转义仍交给 json_encode。普通行中的 FLOAT、DOUBLE 保持 PHP float。两条路径都不修改进程的 `precision`、`serialize_precision` 或区域设置。验收见 [S47 至 S50](RFC.md#field-regression)。

```mermaid
flowchart LR
    A[行字段] --> B{物理类型}
    B -->|JSON DOUBLE| C[生成可往返的 JSON 数字]
    B -->|FLOAT 或 DOUBLE| D[解包为 PHP float]
    D --> E[普通事务回调]
    D --> F[XA 按历史列名打包成 8 字节]
    F --> G[SQLite 保存准备段]
    G --> H[终态按准备时的结构还原 float]
    H --> I[XA 终态回调]
```

FULL 中的 ENUM、SET 成员按列字符集解释。对 latin1 等需要转码的字符集，先用 `iconv` 转为 UTF-8，再按成员顺序与历史定义比较。即使原始字节相同也不能跳过有语义差异的转码。无法转换或成员不符时抛 `BinlogException`，不覆盖历史定义或推进位点。无历史结构的底层行解码仍按可用元数据返回成员或编号。

**字符集映射。** [Layout](src/Binlog/Field/Layout.php) 校验 FULL 成员，[ColumnResolver](src/Schema/Builder/ColumnResolver.php) 解析 DDL 中的十六进制成员。两条路径需要转码时共用 [Charset::decodeMember()](src/Schema/Builder/Charset.php)，无 BOM 的多字节编码显式指定字节序。历史列定义来自结构快照，FULL 只提供校验依据。

| MySQL 列字符集 | 解释 FULL 成员字节的方式 |
|---|---|
| `utf8`、`utf8mb3`、`utf8mb4`、`ascii` | 直接与历史成员比较，按 MySQL 字符集别名规则将 `utf8` 归一化为 `utf8mb3` |
| `binary` | 十六进制成员直接还原为原始字节，按字节和顺序比较，不转码 |
| `utf16`、`utf16le`、`utf32`、`ucs2` | 依次使用 `UTF-16BE`、`UTF-16LE`、`UTF-32BE`、`UCS-2BE` |
| `latin1`、`ujis`、`koi8r`、`koi8u` | 依次使用 `Windows-1252`、`EUC-JP`、`KOI8-R`、`KOI8-U` |

`binary` 的 ENUM、SET 成员在内存中保留字节。导出列定义时将成员写成 `X'...'`，例如 `enum(X'61',X'e9')`。这样 SQLite 的 JSON 结构和 XA 的列快照可以无损往返，避免把 `e9` 当作 UTF-8 字符。首次采集时，[MySQL 8.0](https://github.com/mysql/mysql-server/blob/8.0/sql/dd/impl/system_views/columns.cc#L67-L100) 和 [MySQL 8.4](https://github.com/mysql/mysql-server/blob/8.4/sql/dd/impl/system_views/columns.cc#L67-L100) 的字典视图会将二进制 ENUM、SET 的字符集和排序规则同时置为 NULL。仅针对这两种类型，在写入前恢复 `binary` 标识并规范化成员。恢复时共用类型解析器，行值仍返回原始字节。验收见 [S37](RFC.md#binary-members)。

首次采集分别核对 ENUM 和 SET 字典表示，不假定两种类型以相同方式输出非 UTF-8 字节。执行 `CONVERT TO CHARACTER SET binary` 时要区分内存中的文本和列的原始字节，按转换前的列字符集恢复成员。已是 binary 的成员不变。UTF-8 成员沿用自身字节。已知单字节编码及定长或显式字节序的 Unicode 编码通过反向编码并回读核对文本。对 cp932、sjis、gbk 等未建立唯一反向映射的多字节字符集，仍支持原有的成员解码，但转换为 binary 时停止。缺少编码映射或回读与原文不一致时同样停止。必须在发布结构前验证转换，不能依赖 FULL 提供的可选元数据。验收见 [S45](RFC.md#binary-convert)。

其余字符集只有在能确认编码对应关系时才转换。若平台缺少所需转换能力、输入字节非法或转换后成员的顺序和值不符，抛 `BinlogException`。禁止忽略非法字节、近似替换或回退到原始字节比较。`Charset::DEFAULTS` 能推导默认排序规则，不代表当前平台能转换该字符集。MINIMAL 不含成员定义时直接按历史定义解码，普通文本字段保留原始字节。字节对照见 [S29](RFC.md#charset-cases)。

<a id="ddl-impact"></a>

### DDL 的数据影响

表结构相同也可能有大量数据变动。`TRUNCATE TABLE`、删除表或库、删除或清空分区、交换分区时，保留原始 DDL，不能据此合成逐行 INSERT 或 DELETE。调用方应处理 DDL，或在无法同步时抛异常阻止确认。`getSchemaChanges()` 表达结构变化，不能用它推算受影响行数。

**事件归属。** [SubscriptionSchema](src/Binlog/SubscriptionSchema.php) 在过滤前读取原语句的 `isSingleTable()`。AST 仅描述语句，范围裁剪和结构演进仍分别属于订阅层和结构仓库。[Event::ddl()](src/Event.php) 仅为单表操作填充表名和结构。`getSchemaChanges()` 只列出订阅范围内的对象。`getDatabase()` 返回订阅库名。

| 操作 | `getTable()` 与 `getSchema()` | `getSchemaChanges()` |
|---|---|---|
| CREATE / ALTER DATABASE | 均为 `null` | 空列表 |
| DROP DATABASE | 均为 `null`，与表数量无关 | 每张原表一项，保留删除前结构 |
| 单表 CREATE、ALTER、TRUNCATE 和单对 RENAME TABLE | 表名及操作后结构。改名取新名 | 一项，含适用的前后结构 |
| 单表 DROP TABLE | 原表名和删除前结构，原表不存在时无结构 | 一项，删除后的表名和结构为空 |
| 多表 DROP TABLE、多个改名对、EXCHANGE PARTITION | 均为 `null`，即使过滤后只剩一项 | 按语句顺序列出涉及的订阅表或改名对 |

`Event::$databaseCollation` 用于本地持久化，按内部属性处理。库级操作仍应交付原始 SQL。CDC 在处理数据库选项时只演进影响后续表定义的默认值，识别 ENCRYPTION 不代表需要保存加密配置。判断省略库名时要结合后续选项语法，保留实际名为 `encryption` 的库。省略库名的日志形式见 [S33](RFC.md#database-options)，两版本的 DEFAULT 写法均保留原文。

[PartitionParser](src/Schema/Parser/PartitionParser.php) 保存分区名和交换表名。[DdlScope](src/Binlog/DdlScope.php) 分别按 QUERY 默认库补全两端库名，判定订阅范围。双方都在订阅库内时，必须能从该事件对应的历史结构中取得两张表。单独使用 SchemaRepository 演进列定义时，交换不改变列结构，无需加载另一张表。

分区标识符去掉 SQL 引号后保留大小写，`lower_case_table_names=1` 只折叠库表名。结构未变时无需重写表定义。交换前后的具体行值和事件字段见 [RFC 分区示例](RFC.md#ddl-examples)。

```mermaid
flowchart TD
    A["EXCHANGE PARTITION"] --> B["解析分区名、分区表和交换表"]
    B --> C{"能确定双方归属？"}
    C -->|否| X["停止并保留原断点"]
    C -->|是| D{"订阅库内有几张表？"}
    D -->|两张| E["交付一条 DDL，保留双方和分区"]
    D -->|一张| X
    D -->|零张| F["按外库空事务处理"]
    E -->|回调成功| G["确认 DDL 结束位置"]
    E -->|回调失败| X
```

当前通过 `getSql()` 和 `getSchemaChanges()` 读取原文与结构变化。第二阶段增加[有序 DDL 操作列表](#ddl-operations)，解析同一条语句时一并提取。参见 [RFC DDL 示例](RFC.md#ddl-examples)。

[顶层 QUERY 识别](src/Binlog/QueryClassifier.php) 按对象关键字组合判断。`CREATE SPATIAL REFERENCE SYSTEM` 不改变订阅库表，按无相关事件处理。`CREATE SPATIAL INDEX`、`CREATE FULLTEXT INDEX` 和 `CREATE UNIQUE INDEX` 仍进入索引解析。已经识别为相关表结构语句却解析失败时必须停止。

<a id="transaction-status"></a>

## 4. 事务结果、交付和 XA

`subscribe()` 按 binlog 结束段顺序交付包含订阅库事件的事务。提交和回滚共用一个回调，**不提供回滚过滤开关**。CDC 保留日志中实际出现的行及原顺序，调用方根据事务结果、事件类型和历史表结构决定是否处理。

[TransactionAssembler](src/Binlog/Transaction/TransactionAssembler.php) 保留本段行，结束方式由 [TransactionBoundary](src/Binlog/Transaction/TransactionBoundary.php) 判定。[SubscriptionSession](src/Runtime/SubscriptionSession.php) 和 [CheckpointStore](src/Storage/CheckpointStore.php) 共用 `XaPhase::usesPreparedBranch()`，只对独立的两阶段结束段执行恢复与清理。含 DDL 的普通事务如果出现回滚，内存结构已发生变化，当前会停止并保留旧断点。

组装器保留完整的事件顺序，并单独收集其中的 DDL 引用。`isDdl()` 直接判断列表是否为空。确认时仅遍历 DDL 列表，混合事务保持一次交付和一次原子确认。严格订阅在 ROWS 事件进入行循环前检查列位图，NULL 位图仍逐行读取。外库行和只读 `rows()` 不套用严格订阅策略。`rows()` 构造 NamedRow，订阅直接构造业务 Event，二者共用列名映射。恢复 XA 时仍按当前配置逐行重新检查。两处都只检查实际存在的那一侧镜像，INSERT 缺少前镜像、DELETE 缺少后镜像均属正常。行事件的语句结束标志统一决定表映射和原始 SQL 的清理时机。

### 公开结果与内部阶段

```php
enum TransactionStatus: string
{
    case COMMITTED = 'COMMITTED';
    case ROLLED_BACK = 'ROLLED_BACK';
}
```

[Transaction](src/Transaction.php) 提供 `getStatus(): TransactionStatus`、`isCommitted(): bool` 和 `isRolledBack(): bool`。两个判断方法从同一状态派生。内部 [XaPhase](src/Binlog/XaPhase.php) 区分准备、单阶段提交、本段直接回滚和两阶段结束。`PREPARE` 没有最终结果，不能标成已提交或已回滚，也不进入业务回调。

| 观察到的日志边界 | 交付内容 | 结果 |
|---|---|---|
| 普通 XID、COMMIT，成功的独立 DDL | 按原顺序交付本段的订阅库事件 | `COMMITTED` |
| 普通 ROLLBACK | 保留本段实际记录的订阅库行及原始前后镜像 | `ROLLED_BACK` |
| 单阶段 XA 提交（`one_phase=1`） | 直接交付本段的订阅事件，不创建或查找待决记录 | `COMMITTED` |
| 两阶段 XA PREPARE（`one_phase=0`） | 只持久化准备段和位点 | 等待最终决定 |
| 本段 XA END 后直接 ROLLBACK，未经过 PREPARE | 核对分支标识，保留本段内存中的行，无需查找或删除准备段 | `ROLLED_BACK` |
| 独立的 XA COMMIT 或 XA ROLLBACK 结束段 | 按完整分支标识从 SQLite 恢复准备段的行、顺序和历史结构 | 分别为 `COMMITTED`、`ROLLED_BACK` |
| 已确认没有订阅库事件的结束段 | 无回调，仍按对应事务类型确认进度 | 无公开结果 |

[XaPrepare](src/Binlog/Data/XaPrepare.php) 从 `XA_PREPARE_LOG_EVENT` 读取 `one_phase` 标志和完整分支标识。[TransactionBoundary](src/Binlog/Transaction/TransactionBoundary.php) 核对已收到同一分支的 `XA END` 后，按该标志区分提交与准备。单阶段提交不等待独立结束段，不触发 `onMissingXa`。

例如 A、B 已准备，C 单阶段提交，随后 B 回滚、A 提交。三笔均有订阅事件时，回调顺序为 C、B、A。确认 C 后 A、B 仍待决，确认 B 后只剩 A，确认 A 后待决集为空。见 [XA 交错提交与回滚用例](tests/Integration/XaTest.php#L232)。

状态描述日志段的结束方式。非事务表的修改可能在回滚后仍生效，也可能出现在独立的日志段。调用方可从 DML 事件的 `getSchema()->engine` 读取当时的引擎。订阅交付时不按引擎删行、不自动交换前后镜像或生成反向 DML，也不拼接独立的日志段。源端未记录的回滚无法交付。语句结束、心跳、XA END 和回滚到保存点均不代表最终结果。

混合引擎事务的验证要分别保存源表最终行、实际日志组和 CDC 回调三份结果。对照每组的错误码、GTID、XA 标识和结束位点，不能仅从客户端发出的 ROLLBACK 推断回调次数。两个版本的 MyISAM 样本在 XA ROLLBACK 后均留下普通 COMMIT 组，按日志交付 COMMITTED，不追加 XA 回滚回调。离线验证与实机采样分别见 [S21 至 S24](RFC.md#rollback-cases) 和 [S36](RFC.md#engine-cases)。

### 如何区分两条 XA 回滚路径（当前实现）

先检查当前日志段的状态，再决定是否访问 [XaStore](src/Storage/XaStore.php)。状态判断不能依赖 SQLite 查找是否成功。

1. 当前段有 XA START 和匹配的 XA END，未 PREPARE 就读到同一标识的 XA ROLLBACK。组装器直接结束本段，`getPrepareGtid()` 为 `null`。只确认当前位点，不调用 `restore()` 或 `forget()`。缺少 END 或标识不一致则停止。
2. 读到独立的 XA 结束段，当前没有活动分支。必须恢复已持久化的准备段。已确认订阅行数为零时自动略过业务回调。查无记录时进入[缺失决策](#phase1)，未获明确授权则报 `XA_NOT_FOUND`。载荷损坏一律报 `INVALID_XA`，禁止跳过。
3. 起点之前已准备的分支也遵守第二条规则。`XA RECOVER` 可以发现分支标识，无法补出准备段的行与涉库范围。即使怀疑仅涉及外库也不能直接跳过。[S16](RFC.md#scenarios)、[S24](RFC.md#rollback-cases)、[S25](RFC.md#review-cases) 分别检查起点、记录完整性和本段状态。

### 从结束段到本地确认（当前实现）

```mermaid
flowchart TD
    A{"两阶段 XA 准备？"} -->|是| C["校验并保存准备段和位点<br/>无业务回调"]
    A -->|否| B{"事件来自哪一段？"}
    B -->|普通或单阶段| M["使用本段事件"]
    B -->|本段 XA 直接回滚| T{"已 END 且标识相同？"}
    T -->|是| M
    T -->|否| X["停止，保留原断点"]
    B -->|独立 XA 结束段| D["按完整 XA 标识<br/>恢复并校验准备段"]
    D -->|损坏| X
    D -->|缺失| N{"onMissingXa 严格返回 true？"}
    N -->|否或抛异常| X
    N -->|是| J["只推进位点<br/>不删除准备记录"]
    D -->|有效| E{"有订阅库事件？"}
    M --> E
    E -->|无| F["普通空事务可批量确认<br/>XA 立即确认"]
    E -->|有| G["按结束标记确定状态<br/>校验镜像并同步回调"]
    G -->|抛异常| X
    G -->|正常返回| H["普通 DML 按策略确认<br/>DDL 与 XA 原子提交状态及位点"]
    H -->|写入失败| X
```

- 两种最终结果执行相同的行镜像检查和确认规则。遇到未知事务边界、无法安全处理的结构变化或镜像校验失败时停止。独立 XA 结束段缺失准备记录时不能当成空分支。
- 回调期间持有订阅锁，不持有 SQLite 写事务。回调内读取的是上次已提交的断点。订阅层只同步调用一次业务回调，忽略其返回值。抛异常会中断交付，正常返回后按[断点策略](#checkpoint-tracker)处理。异步工作由调用方负责，见 [RFC 确认规则](RFC.md#rollback)。
- 默认对有事件的事务在回调成功后立即确认。两阶段 XA 只在结束段确认时删除准备段。外库 XA 也保存空的准备记录，以便识别结束段。
- 普通空事务只保留末笔边界，累计 1,000 笔或首笔等待满 1 秒后在事件或心跳上刷新。也可合并到下一次立即确认或已验证的轮转。只使用完整事务结束时冻结的位置、时间和 GTID。
- 回调中调用 `stop()` 后正常返回会先确认本笔。其他协程请求停止时，下一次处理事件可退出，正常退出会刷新已完成的事务，丢弃尚未交付的部分。停止不会抢占执行中的回调。

<a id="checkpoint-tracker"></a>

#### 跟踪处理进度与持久化边界

在同一源 UUID 的连续日志历史中，已持久化位置 ≤ 已处理位置 ≤ 已读取位置。顺序由源端日志文件次序和文件内位置确定。前两者只能落在完整事务或验证通过的文件头边界。`getCheckpoint()` 仅返回 SQLite 状态。[配置契约](RFC.md#checkpoint-policy)与[验收场景](RFC.md#checkpoint-cases)分别约束行为和故障结果。

```mermaid
flowchart TD
    A["SubscriptionSession 验证并交付"] --> B{"回调或决策成功？"}
    B -->|失败| X["停止，不补写"]
    B -->|成功或无需回调| C{"DDL、XA、已验证轮转？"}
    C -->|是| D["合并此前进度，按旧落盘位置提交一次"]
    C -->|否| E["冻结完整边界、时间和 GTID"]
    E --> F{"数量、时间到期或正常退出？"}
    F -->|否| A
    F -->|是| D
    D -->|成功| G["更新已落盘位置，清空计数及期限"]
    D -->|失败| X
    G --> A
```

1. [SubscriptionSession](src/Runtime/SubscriptionSession.php) 处理顺序交付。回调或显式缺失决策完成前，不登记该笔。停止请求在当前回调返回后生效。异常直接离开，不在 finally 中刷新。
2. [CheckpointTracker](src/Runtime/CheckpointTracker.php) 只保存位置、事务时间、末笔 GTID、计数和单调时钟期限，不持有待写事务对象。普通非空事务按配置计数，空事务独立计数。取两组首笔到期时间的较早值，任一组达到条件都只写一次，随后清空两组。心跳或半笔事务只能触发检查，不提供新的确认位置。回调期间不持有写事务，不使用后台协程。
3. DDL、XA 各阶段、批准跳过的缺失结束段及已确认文件头直接从最后落盘位置推进。写入前不单独刷新前序 DML。已有准备段与位点同事务删除，批准缺失时只更新断点，保留其他准备段。使用 WAL 和 FULL 同步级别。批次扩大故障后的重复交付范围，不提供下游恰好一次保证。
4. 跳转工作库由 CheckpointStore 标识。只读普通 DML 和空事务时不写工作库断点，也不因计时和正常结束补写。DDL、XA 和轮转仍按顺序提交工作状态。会话把最后完整事务的时间和 GTID 交给 [Seek](src/Runtime/Seek.php)，正式断点取目标前 B。GTID 跳转第二次读取时复核目标组，文件跳转在同一次读取中验证目标组，验证成功后才允许发布，工作库的中间位置不作为正式起点。验证结果见 [S111 至 S120](RFC.md#checkpoint-results)。

仅同步已提交事务的调用方可以直接过滤回滚。下面的示例假设业务允许忽略所有回滚段。涉及非事务表时，应根据实际业务规则逐行判断。

```php
$cdc->setOnTransaction(static function (Transaction $tx) use ($sync): void {
    if ($tx->isRolledBack()) {
        return;
    }
    $sync($tx);
})->subscribe();
```

### 为什么可以越过待决 XA 推进位点

[XaStore](src/Storage/XaStore.php) 用完整的 `gtrid + bqual + formatID` 关联同一分支。PREPARE 持久化当时的表定义、前后镜像、SQL 引用和准备段信息。单阶段 XA 直接按提交处理，不生成待决记录。

假设 A、D 都包含订阅库行，下面用同一源的 GTID 序号简写日志顺序。P100 等表示该段结束后的文件位置，恢复使用文件和位置。

| 日志段 | 业务回调 | 本地提交后的位点 | SQLite 待决分支 |
|---|---|---|---|
| 100 · PREPARE A | 无 | P100 | A |
| 101 · 普通 B | B | P101 | A |
| 102 · 普通 C | C | P102 | A |
| 103 · PREPARE D | 无 | P103 | A、D |
| 104 · 普通 E | E | P104 | A、D |
| 105 · COMMIT A | A · `COMMITTED` | P105 | D |
| 106 · ROLLBACK D | D · `ROLLED_BACK` | P106 | 空 |

若 P104 提交后进程被强杀，恢复时校验 P104，读取 105，再从 SQLite 取回 A 的行和原始结构。B、C、E 都无需再次交付。若 106 的回调抛异常，位点停在 P105，D 仍待决。重启重试 D 的回滚回调，正常返回后才确认 P106 并移除 D。只要断点文件及后续日志完整，准备段所在的更早文件可以已被清理。若待决状态只在内存中，恢复就需要回退到最早的未决分支之前并处理已交付的中间事务。

[Transaction](src/Transaction.php) 对 XA 提交与回滚均用 `getGtid()` 和文件位置标识结束段，`getPrepareGtid()` 保留准备段 GTID，`getXaId()` 返回 XA 分支标识。匿名事务可能没有 GTID。`getXid()` 表示日志事务标识，不能用来关联 XA 两段。

## 5. SQLite 提交和崩溃恢复

[CheckpointStore](src/Storage/CheckpointStore.php) 使用本地 SQLite、WAL 和 `synchronous=FULL`。更新位点时按源 UUID、旧文件名和旧位置匹配唯一记录。匹配失败回滚整次写入，防止过期的内存状态覆盖已提交进度。

| 表 | 保存的内容 | 更新时机 |
|---|---|---|
| `cdc_checkpoint` | 单行，源、订阅库、下一读取位置、last_gtid、时间、大小写模式和库级元数据 | 每次实际确认 |
| `cdc_schema` | 每表一行，有序列定义、索引和解码元数据 | 初始化、重置及受影响的 DDL。普通 DML 不重写 |
| `cdc_xa_transaction` | 每个待决分支一行，准备段 GTID、文件和起止位置、版本头、计数和摘要 | 两阶段 PREPARE 插入，结束段确认时删除 |
| `cdc_xa_chunk` | 按 xid、sequence 定位，存放含校验摘要的二进制事件块 | 与分支头和位点同事务写入或删除 |

SQLite 的普通位点 UPDATE 只在当前写连接内复用。带结构头的更新单独准备，两者都检查原 UUID、文件和位点，写事务失败或关闭连接时释放缓存语句。XA 恢复逐块校验。订阅构建独立集合，跳转时校验后直接释放该块。回调前结束 SQLite 读取，不能依赖回调后的分支记录继续遍历。

表定义通过 `SnapshotCodec::encodeTable()` 与 `decodeTable()` 往返，DDL 确认和 XA 准备共享有序列及表元数据的表示。断点使用 v10，不迁移旧格式。XA 载荷使用 v6。结构在块内复用，来源 SQL 按语句跨块共享，按表提取浮点列名。仅将镜像中存在且非 NULL 的浮点值用 `pack('e')` 保存，恢复时按相同列名读取 8 字节小端 DOUBLE。由此消除 PHP 序列化浮点文本造成的舍入，同时保持 BLOB、普通字符串、NULL 和缺列原样。开发阶段只实现当前格式的读写。版本字段用于防止误读，遇到不匹配的记录就停止，不切换到旧解码逻辑，也不自动迁移或重置。独立的 XA COMMIT 和 XA ROLLBACK 都恢复准备段并校验载荷摘要、结构和行数，处理成功后才在同一 SQLite 事务中删除准备段并推进位点。本段直接回滚不涉及待决表。监控接口仅取头部，不读取全部行。

| 中断时刻 | 下次恢复会发生什么 |
|---|---|
| 读到一半或 DDL 只在内存中生效 | 从旧位点重新组装，使用旧表结构 |
| PREPARE 写入中断 | 准备段与位点一起回滚或一起提交，恢复时分别重读或等待结束段 |
| 业务已写入下游，本地尚未提交 | 可能重复回调。两阶段 XA 保留准备段，本段直接回滚从旧位点重新组装 |
| XA COMMIT 或 XA ROLLBACK 已在本地确认 | 位点已越过结束段，待决记录已经删除 |
| 只收到目标文件名，还未验证文件头 | 仍从旧文件恢复，不能提前清理旧文件 |

本地提交与外部业务写入没有共同事务。下游可在自己的业务事务中同时登记结束段 GTID 和处理结果。匿名事务可在同一连续日志历史内用源 UUID、文件名和结束位置识别。源端重建或显式重置后，需要重新核实去重范围。

**重置与清空。** `reset()` 跳过旧快照解码，先在源端采集并验证新起点。随后在一个 SQLite 事务内移除四张 CDC 表、按当前格式建表并写入新快照。任何一步失败都保留原状态。`clear()` 只执行本地移除，保留数据库文件和锁文件。两者均不检查本地待决数。详见 [RFC 管理操作](RFC.md#startup)。

<a id="vacuum"></a>

### 手动回收 SQLite 空间

`MysqlCdc::vacuum(): void` 复用 `manage()` 的实例占用检查和订阅锁。由调用方在维护窗口显式调用。`stop()` 只发出停止请求，须等订阅返回或只读生成器释放锁。锁冲突沿用 `SubscriptionLockedException`。不在确认、重连、清空、重置或 XA 清理路径中自动执行。

1. `CheckpointStore` 在锁内检查 `sqlitePath`。文件不存在时直接返回。已有文件即使经过 `clear()`，仍可整理。无需查询源端、加载表结构或解析 XA。
2. 在独立的本地可写连接上直接执行 `VACUUM`，不套用断点写入事务。整理期间保留断点、结构、时间、GTID 和所有待决分支，不顺带删除记录或操作临时目录。
3. SQLite 失败沿用 `STORAGE_ERROR`，不进入断线重连。退出时关闭连接并释放本次持有的锁。成功与否不按主文件或 WAL 的字节变化判断。验收见 [S162](RFC.md#vacuum-cases)。

## 6. 资源边界

宽表的列映射和事务行数组都随列数增大，二进制字段在回调前完整解码。[V09](RFC.md#capacity) 通过跨位图边界的多行和独立大字段事务观察进程内存，同时核对最后一列和实际确认位点。

- 正常运行的内存包括订阅库结构、语句映射、单包、当前事件缓存及块编码副本。完整事务按需转入本地文件。
- 待决分支持久化后不必全部驻留内存。SQLite 文件和 WAL 需要预留空间。等待时间不代表回滚，禁止依据年龄丢弃分支。
- 串行回调会把下游等待时间计入消费延迟。回调再访问源库时可能遇到待决 XA 持有的行锁。回调失败应向上传播，保留可重试的断点。
- 直接续读、大事务峰值和积压分支的验证计划见 [RFC 容量验证](RFC.md#capacity)。当前未承诺生产吞吐量。

<a id="buffers"></a>

### 6.1 表选择、事件集合和分块

[公开约定](RFC.md#buffers) · [验收 S145 至 S158](RFC.md#buffer-cases)

```mermaid
flowchart TD
    A[连续物理事件和字节校验] --> B{类型}
    B -->|DDL| C[演进全库结构并保留 DDL]
    B -->|TABLE_MAP| D{表命中}
    D -->|否| E[登记忽略 ID 仍跟踪事务边界]
    D -->|是| F[逐行解码和计数]
    F -->|跳转中的普通行| E
    F -->|订阅或待准备 XA| G[事件缓存]
    C --> G
    G --> H{超过软阈值}
    H -->|否| I[内存集合]
    H -->|是| J[匿名临时文件]
    I --> K{完整组}
    J --> K
    K -->|PREPARE| L[分支头和有序块随断点提交]
    L -->|独立终态| M[逐块恢复并验证完整分支]
    M -->|订阅| N[非空事务同步回调一次]
    M -->|跳转| W[只处理工作库分支及进度]
    K -->|普通非空| N
    N --> O[按确认策略落盘]
```

1. 在 TABLE_MAP 使用订阅库的名称归一化规则。与外库共用忽略映射，未知 ID 继续报错。DDL 始终作用于整库。先计物理跨度，再按命中行和 DDL 计事件数。跳转普通行省去具名行对象和缓存，仍验证字段、镜像和限额。XA 在准备时固定行集合，恢复不再次过滤。
2. 软阈值按事件固定开销、字段数量和字符串字节估算，独立于日志硬上限。小事务保留内存数组。溢出后按块顺序追加，块按约 256 KiB 的估算开销拆分，单行可单独超出目标。DDL 对象保留内存引用，混合事务按原位置读取。事件集合只读，数量直接取计数。逆向从末块向前处理，使用相同的缓存策略构建独立结果，全部成功后返回。
3. 在指定本地目录排他创建随机文件，立即 unlink 后再写数据。每块含首尾长度、续用来源偏移和校验摘要，迭代器独立定位。强杀后由系统回收打开的匿名文件。只有最后一个集合或迭代器释放后文件才真正关闭。不通过文件名重开，不清扫目录，不复用 GTID 跳转工作库。文件出错停止，正式恢复只依赖 SQLite 和源端日志。
4. 临时文件和 SQLite 中的 XA 事件块复用编码，编码后直接写入，不压缩，也不提供压缩开关。每块保存结构和有序行，跨块来源沿用[语句共享规则](#lifecycle)，浮点按二进制往返。XA 头记录版本、时间、行数、块数、字节数及分支摘要。恢复先检查限额，再按连续序号核对各块、总量和分支摘要。损坏不能降级为缺失。零行分支有头无块。准备写入、结束删除及管理操作均由 CheckpointStore 在原有 SQLite 事务内完成。工作库按头的来源读取原库或本地块，正式发布先删除已结束旧分支再合并新头和块，允许重用 XID。

本地分块用于限制事务在内存中的驻留量。调用方负责为 `tempDir`、SQLite 和 WAL 预留磁盘空间并监控积压。临时文件或 SQLite 写入失败时停止，保留最后持久化的恢复状态。MySQL 网络 zlib 设置只影响传输。容量与写入失败见 [V02 至 V04](RFC.md#capacity)。

<a id="sql-design"></a>

## 7. 第二阶段　逆向事件、单条 SQL 与 DDL 操作

[Transaction](src/Transaction.php) 管理一笔事务内的事件顺序，[Event](src/Event.php) 描述一次变化，`Sql` 提供同一语句的两种输出。调用方可独立使用逆向事件，无需连接 MySQL。两个转换入口都在交付后按需调用，不改变组装过程、XA 载荷或确认逻辑。公开契约见 [RFC](RFC.md#sql-replay)，验收见 [S51 至 S60](RFC.md#sql-cases) 及 [S69 至 S72](RFC.md#phase2-cases)。

```mermaid
flowchart TD
    T["Transaction"] -->|getEvents| F["原事件 A → B → C → D"]
    T -->|toBackEvents| R["按 D、C、B、A 逐个构造新事件"]
    R -->|含 DDL 或镜像不足| X["整笔逆向失败，不返回部分列表"]
    R -->|全部成功| B["逆向事件 D⁻¹ → C⁻¹ → B⁻¹ → A⁻¹"]
    F --> E["调用方按列表顺序逐个读取 Event"]
    B --> E
    E -->|直接处理| N["其他下游"]
    E -->|toSql| S{"当前事件类型"}
    S -->|DDL| D["Sql 保留原文，仅供审阅"]
    S -->|DML| G["按当前镜像和历史表结构生成单条 SQL"]
    G -->|无法定位或编码| Y["该事件生成 SQL 失败"]
    G -->|成功| Q["Sql 提供模板、参数和纯文本"]
```

### 7.1 事务只负责一笔内的逆向转换

`getEvents()` 和 `toBackEvents()` 返回只读 `EventCollection`。逆向块内也按倒序处理，完整构造后返回，不能部分交付，不合并同一主键的多次变化。原下标 i 在结果中的下标为 `n - 1 - i`，n 为原事件数。

构造新事件时沿用 `Event::dml()` 的字段约定。库名、表名、时间戳与历史 Table 来自原事件，来源 SQL 传 null。沿用已有不可变结构，镜像数组按值传递，不就地修改原事件，不查询当前 SchemaRepository。无需给 Event 添加正向或反向标记。

| 原类型 | 转换规则 | 必要信息 |
|---|---|---|
| INSERT | 创建 DELETE，before 取原 after，after 为 null | 保留已记录的列，定位能力交给下游判断 |
| DELETE | 创建 INSERT，before 为 null，after 取原 before | 所有可写列都有原值，含自增及不可见普通列，不要求生成列 |
| UPDATE | 创建 UPDATE，交换 before 与 after | 两侧已记录的列名集合相同，允许两侧同时缺少某列 |
| DDL | 终止整笔逆向 | 结构变化无法还原被删除的行或列值 |

**部分 UPDATE 先比较列名集合。** `getChangedColumns()` 会把仅在 after 的列视为变更。若原 before 只有 id，after 包含 id 和 note，直接交换会让 note 从变更集合消失。反过来，原 before 独有的 id 会在交换后被误当成要修改的列。因此首版要求两侧列集合相同，比较键的存在性，SQL NULL 计为已知值。通过后复用原有的变更列和镜像完整性判断。参见 [S53](RFC.md#sql-cases)。

跨事务排序由调用方完成。若事务 T1、T2 依次交付，分别含 A、B 和 C、D，恢复时先取 T2 的 D⁻¹、C⁻¹，再取 T1 的 B⁻¹、A⁻¹。应用保留最终结束段的交付顺序和事务边界。XA 采用终态交付顺序，不能按 PREPARE 到达顺序或 GTID 数值排序。是否处理回滚事务由应用根据状态及历史引擎决定。

### 7.2 单个事件生成一个 Sql

对齐 easyswoole/mysqli 的 `CompiledQuery` 字段命名。其 `toDebugSql()` 面向调试，CDC 的纯文本要通过独立执行验证。单独定义 `EasySwoole\MysqlCdc\Sql`，不继承驱动的查询构建器，不要求修改 mysqli。

| 公开成员 | 含义 |
|---|---|
| `public readonly EventType $type` | 输出语句类型，用于区分可执行 DML 和仅保留原文的 DDL |
| `public readonly string $sql` | DML 预处理模板或 DDL 原文 |
| `public readonly array $parameters` | 从零开始的有序标量列表，可直接交给 `Statement::execute()` |
| `toPlainText(): string` | 使用相同的编码结果生成完整 DML，DDL 原样返回 |

`Event::toSql()` 是唯一的 SQL 生成入口。不引入切换返回类型的参数、隐式字符串转换或自动执行方法。预处理走 `Client::prepare($sql->sql)` 和 `$stmt->execute($sql->parameters)`，语句由调用方关闭。文本走 `Client::rawQuery($sql->toPlainText())`。`Client::query()` 接收驱动的 QueryBuilder，不把 CDC 对象传进去。

| 职责 | 输入与结果 |
|---|---|
| SqlBuilder | 读取一个 Event 的实际类型、历史库表名、列和镜像，组装一条 DML，或保留 DDL 原文 |
| TablePlan | 按 Table 复用可写列、自动更新时间列和候选键，按每行 before 选择定位键 |
| ValueEncoder | 按历史 Column 和已解码值产生 SQL 表达式及其绑定值。SET、VALUES 和 WHERE 共用相同规则 |
| Sql | 保留模板、参数和生成时已知的参数位置，负责按需输出纯文本 |

**SQL 生成只看当前事件。** INSERT 按 `Table::columns()` 顺序从 after 取全部可写列。与 DELETE 逆向检查共用可写列定义，排除 `isVirtual()` 和 `isStored()`，用 `array_key_exists` 区分缺列与 NULL。DELETE 仅取 before 中的定位列。

浮点正零和负零按符号区分。UPDATE 读取当前事件的 `getChangedColumns()`，移除生成列，按历史列序从 after 取值写入 SET。没有可写变化则拒绝生成。对 `attributes->onUpdate` 标识的时间列，已变化或仅在 after 出现时显式赋值，两侧都有且相等时自赋值，缺少 after 值时拒绝生成。自赋值不占参数，避免执行时自动写入当前时间。参见 [MySQL 自动更新时间列](https://dev.mysql.com/doc/refman/8.4/en/timestamp-initialization.html)。

**定位始终读取当前 before。** 例如 id 从 100 改为 200，逆向事件的 before.id 为 200、after.id 为 100，因此相同的生成逻辑会写回 100 并定位 200。TablePlan 先检查 PRIMARY，再依次检查 `Table::indexes()` 中的其他唯一索引。各键必须由完整的 NOT NULL 普通列构成，排除前缀、表达式、生成列和含缺失值或 NULL 的候选。只选一个合格键，不拼接不同索引的部分列。SET 参数始终先于 WHERE，见 [S52](RFC.md#sql-cases)。

### 7.3 让预处理与纯文本保持一致

MySQL 的[参数标记](https://dev.mysql.com/doc/refman/8.4/en/prepare.html)只能放在数据值的位置。库、表、列逐段加反引号，内部反引号加倍。字符集与排序规则名取自历史列定义并校验标识符，文本定位条件显式追加该列的 COLLATE，避免转换表达式的默认排序规则影响比较。字符集名从支持的历史字符集中选择，精度、标度从结构化列定义取得。DML 中没有来自原始查询的 SQL 片段。

构建时区分固定片段和参数。每写入一个参数，就记下它在模板中的字节位置，并顺序追加绑定值。`toPlainText()` 依次复制固定片段和该位置对应的字面量。无需重新扫描 SQL、正则替换问号或调用连接转义函数。即使列名含 `?` 也不会错位。纯文本按需生成，不在每个事件里同时缓存两份完整语句。

| 值 | 模板及绑定 | 纯文本与条件 |
|---|---|---|
| SQL NULL | `?`，PHP null | `NULL`，优先于所有类型分支 |
| PHP 范围内的整数、YEAR | `?`，int | 十进制整数 |
| 超出有符号范围的 BIGINT UNSIGNED、BIT | `CAST(? AS UNSIGNED)`，十进制字符串 | 例如 `CAST('18446744073709551615' AS UNSIGNED)`，不经 float |
| DECIMAL | `CAST(? AS DECIMAL(p,s))`，保留标度的十进制字符串 | p、s 为历史精度与标度，示例见 S52 |
| FLOAT、DOUBLE | `?`，有限 PHP float | 使用可往返、与区域和 PHP 精度配置无关的数字格式，带指数以表达浮点类型 |
| DATE、TIME、DATETIME、TIMESTAMP | `?`，解码后的日期时间字符串 | 单引号包裹，保留符号和小数秒，TIMESTAMP 使用 UTC |
| BINARY、VARBINARY、BLOB | `UNHEX(?)`，大写十六进制字符串 | `UNHEX('00FF')`，空字节串写作 `UNHEX('')` |
| CHAR、VARCHAR、TEXT | `CONVERT(UNHEX(?) USING cs)`，原列字节的十六进制 | cs 为历史列字符集，保留 latin1 等非 UTF-8 字节 |
| JSON | `CAST(CONVERT(UNHEX(?) USING utf8mb4) AS JSON)`，JSON 文本的十六进制 | 以解码后的 JSON 逻辑值为准，不承诺恢复内部二进制布局及原生扩展类型 |
| ENUM、SET | `CAST(? AS UNSIGNED)`，历史成员对应的序号或掩码十进制字符串 | 优先使用日志原始数值，缺少原值时只允许唯一还原 |
| 空间列 | `ST_GeomFromWKB(UNHEX(?), 0)`，去掉 4 字节 SRID 后的 WKB 十六进制 | 首版仅接受 SRID 0，其他情况拒绝生成 |

字符串参数只包含约定格式的数字、日期时间或十六进制字符。任意业务字节均先转十六进制，避免连接字符集或反斜线模式改变含义。对象中的参数是**实际绑定值**，例如二进制 `00FF` 对应四个 ASCII 字符 `'00FF'`。编码规则参考 MySQL 的[类型转换](https://dev.mysql.com/doc/refman/8.4/en/cast-functions.html)、[UNHEX](https://dev.mysql.com/doc/refman/8.4/en/string-functions.html)、[ENUM](https://dev.mysql.com/doc/refman/8.4/en/enum.html)、[SET](https://dev.mysql.com/doc/refman/8.4/en/set.html) 和 [WKB 构造函数](https://dev.mysql.com/doc/refman/8.4/en/gis-wkb-functions.html)。

### 7.4 失败范围和执行条件

| 调用与异常 | 原因 | 结果 |
|---|---|---|
| `toBackEvents()` 抛 `EventReversalException` | `IRREVERSIBLE_DDL` | 纯 DDL 或混合事务含 DDL，整笔不可逆 |
| 同上 | `INCOMPLETE_IMAGE` | DELETE 缺少可写列，或 UPDATE 两侧列集合不同，整笔不可逆 |
| `toSql()` 抛 `SqlGenerationException` | `NO_LOCATOR` | 当前 UPDATE 或 DELETE 没有可用唯一键 |
| 同上 | `MISSING_VALUE` | 当前 INSERT 缺可写列，或 UPDATE 缺必要的目标值 |
| 同上 | `NO_WRITABLE_CHANGE` | 当前 UPDATE 没有可重建的可写变化 |
| 同上 | `UNSUPPORTED_VALUE` | 类型、字符集、成员或空间值超出编码范围 |

逆向异常保留原事件从零开始的下标。SQL 异常只描述当前事件，列表中的位置由遍历方掌握。两者均给出原因、库表及相关列，不附行值、参数或完整 SQL。异常若离开回调，沿用现有的未确认重试流程。

**整笔逆向成功仅保证事件列表完整。** 例如没有唯一键的 INSERT 可逆向为 DELETE，其他下游仍可读取镜像。生成该 DELETE 的 SQL 时才会报 `NO_LOCATOR`。逐条转换失败不会撤销调用方已经执行的语句。应用若要在执行前发现整笔的 SQL 生成错误，可先收集全部 `Sql` 再写入。目标库执行阶段的事务、失败回滚和幂等仍由应用控制。

逆向集合可以单独转入文件。只有逐条调用 `toSql()` 才分配相应模板和参数。收集整笔 SQL 会增加内存消耗，十六进制参数的字符数是源字节数的两倍。

执行两种 DML 都假设目标结构及起始行状态匹配、连接使用 utf8mb4、`time_zone='+00:00'`、SQL_MODE 接受相应值。显式恢复自增列的 0 需要 `NO_AUTO_VALUE_ON_ZERO`。组件不修改会话、不切换库名、不自动处理冲突。参见 [MySQL 时间类型](https://dev.mysql.com/doc/refman/8.4/en/datetime.html) 和 [SQL 模式](https://dev.mysql.com/doc/refman/8.4/en/sql-mode.html)。

DDL 原文可能依赖源会话的默认库和解析模式。事件上的订阅库名不足以重建全部上下文，且许多 DDL 会[隐式提交](https://dev.mysql.com/doc/refman/8.4/en/implicit-commit.html)。因此保留原文供审阅，不解析其中的问号，也不通过改写 DDL 生成逆操作。回滚状态、XA 终态与回调确认继续遵循[第 4 节](#transaction-status)，不新增 SQL 生成专用的订阅分支。

<a id="ddl-operations"></a>

### 7.5 从同一次 DDL 解析取得操作列表

`Event::getDdlOperations()` 返回按语句声明顺序排列的 `list<DdlOperation>`。每项为只读对象。它描述日志中声明的动作，不能证明条件子句实际命中了表，也不表示影响行数。解析器的内部语法树不作为公开 API。

```mermaid
flowchart LR
    A["原始 QUERY"] --> B["解析一次，保留子句和目标顺序"]
    B --> C["补全默认库并判定订阅范围"]
    C --> D["SchemaRepository 演进结构"]
    C --> E["提取公开操作对象"]
    D --> F["同一个 DDL Event"]
    E --> F
    A --> F
    F --> G["getSql 获取原文"]
    F --> H["getSchemaChanges 获取结构差异"]
    F --> I["getDdlOperations 获取操作列表"]
```

| 字段 | 约定 |
|---|---|
| `type` | `DdlOperationType` 枚举，区分库表动作、列操作、分区维护及交换 |
| `database`、`table` | 解析后的目标库表。库级操作的 table 为 null，改名记录旧对象 |
| `newDatabase`、`newTable` | 改名的目标，其他操作为 null |
| `column`、`newColumn` | 列操作的原名及改名目标，单纯新增或删除使用 column |
| `partitions`、`allPartitions` | 有序分区名列表及是否显式指定 ALL。无分区限定为 `[]`、false，全部分区为 `[]`、true |
| `partitionCount` | COALESCE PARTITION 指定的分区数，其他操作为 null |
| `exchangeDatabase`、`exchangeTable` | EXCHANGE 的另一端，其他操作为 null |

CHANGE、MODIFY、RENAME COLUMN 分别保留 CHANGE_COLUMN、MODIFY_COLUMN、RENAME_COLUMN。分区与表空间维护补充 S86 的四类动作。首批显式区分 CREATE / ALTER / DROP DATABASE、CREATE / ALTER / DROP / RENAME / TRUNCATE TABLE、ADD / DROP / RENAME COLUMN、DROP / TRUNCATE / EXCHANGE PARTITION。枚举由动作与对象组成，如 `DROP_PARTITION`。多表 DROP 和 RENAME 按订阅范围内的目标逐项展开。多子句 ALTER 按语义子句逐项输出，已识别但暂无专用类型的普通改表子句以 `ALTER_TABLE` 表达，保留原文。不给已有专用操作再套一项 ALTER_TABLE。无法判断的结构语句仍按既有规则停止。

`PartitionParser` 在解析时保留名称、ALL 标志和交换表，两端独立补全默认库。大小写、单表归属和跨库拒绝规则沿用[现有 DDL 设计](#ddl-impact)。同库 EXCHANGE 只有一个操作，可对应两项结构变化。每次重读由同一条日志重新生成，操作列表不写入 `cdc_schema`，不改变 DDL 的确认边界。DML 始终返回空列表，保留现有 XA 行载荷。

<a id="phase3"></a>

## 8. 第三阶段　GTID 定位与恢复

本节按单个 GTID 定位管理操作的目标。第 9 节另行定义多个来源的集合如何随管理操作发布。

管理入口只负责构建新的恢复状态，返回 `Checkpoint` 后释放锁。`subscribe()` 不增加起点参数。设 C 为原断点，H 为操作开始时固定的源端日志末尾，目标 GTID 的完整日志组占据区间 `[B, E)`，其中 B 指向该组的 GTID 事件，E 指向结束事件后的下一读取位置。所有位置均含文件名。只在 H 以内查找完整目标，后续写入不延长查找范围。

```mermaid
flowchart TD
    A["取得订阅锁，固定查找上限 H"] --> B{"管理操作"}
    B -->|seekToGtid| C["校验原断点，从 C 演进到目标组之前"]
    C --> D["保留跳转后仍待决的 XA"]
    D --> E["候选状态从目标 GTID 组开始读"]
    B -->|reset 指定 afterGtid| F["在保留的日志中确定目标组结束位置"]
    F --> G["采集当前结构，核对目标之后的结构变化"]
    G --> I["候选状态从目标组之后读，待决集为空"]
    E --> J{"日志连续、边界完整且候选状态有效？"}
    I --> J
    J -->|否| X["丢弃候选状态，保留旧订阅"]
    J -->|是| K["在原 SQLite 的单个事务内发布"]
    K -->|提交失败| X
    K -->|成功| L["返回断点并释放锁"]
```

### 8.1 两个入口共用同一定位规则

复用复制连接、物理事件校验、轮转连续性和 GTID 解码。定位按 GTID 中的 UUID、可选标签和序号完整匹配，不能假设所有组都由当前实例产生。GTID 标识日志组，XA 准备与终态分别定位。匿名事务仍按原顺序参与扫描。查找上限依据文件及位置判断，心跳不能代替物理事件或证明一组已结束。

[GtidLocator](src/Runtime/GtidLocator.php) 从目标 GTID 事件的物理起点 B 加上 `transaction_length` 得到 E，校验 E 不超过本次读取上限，并读到恰好结束在 E 的事件。长度缺失、越界或提前遇到下一组均停止。普通与带标签的组分别读取长度字段，格式参见 [MySQL GTID 事件](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/control_events.cpp#L437-L545)。不能把遇到的第一条 QUERY 当成整组结束，尤其要覆盖 DDL 和行混合的组。不能证明完整边界、日志断档或目标不可达时停止。定位结果是 完整 GTID 及其物理边界 B、E。

### 8.2 从既有状态前移

`seekToGtid(string $gtid, ?callable $onMissingXa = null): Checkpoint` 要求原断点有效且 B 不早于 C。查找前核对订阅身份、文件和位置范围。把 C 的快照和待决记录作为独立演进的起点。在 `[C, B)` 复用原有结构演进、事务组装与 XA 规则。按完整日志组或轮转更新工作状态，不交付业务事件。C < B 时从 C 直接读取，在 B 冻结状态，继续校验到 E 并核对完整 GTID、组长度和起止边界，但不得把目标组的 DDL 或 XA 提前应用到候选状态。

- 普通 DML 不投递。DDL、库级状态、外键检查、表名归属与正常消费相同。未支持的 DDL 中止操作。
- PREPARE 保存历史载荷。独立结束段必须有完整准备记录，校验后只从候选状态移除。`seekToGtid()` 对缺失记录复用第一阶段的判定规则，只取本次显式传入的 `$onMissingXa`。省略时即使实例已注册订阅决策也报 `XA_NOT_FOUND`。仅布尔 true 允许继续，损坏始终停止。所有决策只影响候选状态，失败重试可能再次询问。目标恰为结束段时，应保留它将使用的准备记录。
- 选择独立临时 SQLite 保存演进状态，避免全部待决 XA 同时加载到 PHP。扫描期间不占用正式库写事务。最终以原断点为条件，在正式库同一写事务中更新位置、按需替换结构并合并待决分支。跳转工作库的按需初始化见[第 11.2 节](#seek-cost)。临时库只作工作副本，不通过重命名覆盖运行中的 WAL 数据库，也不作为恢复来源。

目标就是下一组时无需提前消费。若 GTID 位于 C 以前或在 H 以内找不到，返回定位失败，不回退、不转为最新起点。验证见 [S73 至 S75](RFC.md#phase3-cases)。

### 8.3 在指定日志组后重建

`reset(?string $afterGtid = null): Checkpoint` 省略参数时继续走现有最新起点路径。指定 GTID 时无需旧断点。用户明确放弃至 E 为止的日志，包括该组、不再沿用的结构以及全部旧准备段。允许重新读取仍保留的历史，不保证任何历史位置都能与当前结构配对。

1. 在同一源的保留日志中定位完整目标。只要求能校验目标组边界，不要求使用 SchemaRepository 演进被放弃的 DDL。重置不提供对日志损坏或截断的绕过。
2. 采集前后分别记录 P0、P1，核对源身份、库名和大小写模式。采集后重新读取日志清单，供 E 到 P0 的轮转检查使用，定位上限 H 保持不变。P0 不早于 H。对 `[P0, P1)` 应用现有采集窗口检查。应用启用的级联外键检查同样生效。
3. 另外校验 `[E, P0)` 的历史连续性和结构适用性，包含定位期间 H 之后新增的日志。明确的行事务、XA 控制和确认不影响订阅结构的事件可经过。发现相关 DDL、影响范围不明或无法证明结构稳定时拒绝发布。即使后来改回相同结构，中间行也可能使用别的版本。未写入日志的结构变化由调用者确认。
4. 使用 E、最新采集的适用结构和空待决集原子重建。E 之后的日志只用于验证，不能当作已经消费。准备段在 E 之前、终态在 E 之后的分支，由下一次 `subscribe()` 按第一阶段处理，不能伪造空准备段。

例如 G101 准备 A，G102 为可解析的普通事务，G103 提交 A。两条路径的下一读取位置都是 G103，但恢复行为不同。

```mermaid
flowchart LR
    A["C 在 G101 前，目标为 G103 起点"] --> B["seekToGtid 选择 G103"]
    A --> C["reset 选择 G102 之后"]
    B --> D["保留 A 的准备段"]
    C --> E["放弃原待决集合"]
    D --> F["收到 G103 时恢复并交付 A"]
    E --> G["收到 G103 时默认停止，或由 onMissingXa 决定"]
```

因此只要能从 C 正常演进，就优先使用前移。只有明确放弃历史状态且能确认后续结构适用时，才使用指定位置重置。验收见 [S76 至 S78](RFC.md#phase3-cases)。

### 8.4 GTID 定位优化

先以顺序扫描为对照，记录文件数量、扫描字节、定位耗时和内存。[PreviousGtids](src/Binlog/Gtid/PreviousGtids.php) 读取[文件头集合](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_gtid_set.cc#L1279-L1362)。优先探测最新文件，再按[文件头二分策略](#header-search)筛选候选。文件头不可靠时回到逐文件验证。若后续增加索引，仅将完整 GTID 映射到候选文件和范围，必须在同一源及同一日志历史下重新验证。命中索引不能替代 C 至 B 的演进、E 至 P0 的适用性检查或目标组复核。索引失效时可重新定位，不能以旧缓存确认进度。验收见 [S79](RFC.md#phase3-cases)。

### 8.5 三阶段共用约束与增量发布

- 阶段一的缺失决策与阶段三的跳转共用事务处理逻辑。区分真实空记录与缺失。只比较结果是否严格等于 true。订阅时先合并确认未刷新的完整事务及核准的结束段，再响应停止。拒绝或异常绝不触发尾部刷新。
- `forgetPendingXa(string $xid): void` 在订阅锁内按查询返回的 XID 原串原子删除单条本地准备记录，不解析其他写法，不执行源端命令、不改变位点。重复 PREPARE 仅对 XID 唯一性冲突报 `XA_ALREADY_EXISTS`，不覆盖旧值。待决查询从分支头返回 `payload_bytes`，不解码行。结构刷新后旧 XA 的 SQL 仍用历史列名，目标结构由调用方核对。
- 阶段二的 SET 空集合按原位图编码，缺少原值时仅在无歧义时编码为掩码 0。先判定实际可写变化，再处理时间列自赋值。定位字符集和 COLLATE 必须来自同一历史列。
- 跳转在主库同目录独立暂存，锁文件登记随机后缀 `.seek.<32 位十六进制>`。释放锁时清理工作库及其附属文件，若进程中断，下次持锁者只清理已登记的文件。只记录新准备段和旧记录删除标记。按临时新增、删除标记、原库的顺序读取。原分支结束后同名重用不能使已删除的旧载荷重新可见。
- 最终将暂存文件通过 ATTACH 作为只读来源。正式库一个写事务内核对原断点、按标记删除旧 XID、用 INSERT SELECT 合入新记录并更新结构和位点。WAL 下不依赖跨库写事务的原子性，避免载荷经过 PHP 全量复制。临时文件永远不是恢复依据。指定起点重置要求当前目标库存在，无法采集时不发布。

对应验收见 [S81 至 S90](RFC.md#review-xa)。

<a id="finite-scan"></a>

### 8.6 有限范围扫描与发布边界

[BinlogScanner](src/Runtime/BinlogScanner.php) 负责按文件和位置截取复制流。由 ReplicationConnection 直接请求区间起点，复用 BinlogHistory 的连续性和轮转规则。有限范围到达终点就停止，不预取下一条业务事件。正常 EOF 未到终点报 HISTORY_MISMATCH，网络故障向上传递。心跳只表示连接活动。实时订阅沿用无限流。验收见 [S91 至 S100](RFC.md#scan-cases)。

| 内部模式 | 解析的事件体 | 使用位置 |
|---|---|---|
| HEADER | 格式描述、轮转 | 仅需物理边界的有限扫描 |
| GTID | 另取普通、匿名和带标签的 GTID，按需读取 PREVIOUS_GTIDS 原始集合 | 定位、发布前复核、[集合重建](#gtid-baseline) |
| SCHEMA | 格式描述、轮转、普通、匿名及带标签的 GTID 组头、QUERY 和 XA_PREPARE，跳过行值 | 采集窗口、结构适用性 |
| FULL | 全部已支持事件 | 实时订阅、C 至 B 的候选演进 |

```mermaid
flowchart TD
    A["SnapshotBuilder 与 Seek"] --> L["GtidLocator 选候选文件并验证目标组"]
    L --> S["BinlogScanner 截取有限区间"]
    A --> S
    S --> R["ReplicationConnection 读取物理事件"]
    R --> D["EventDecoder 按模式解码"]
    S --> H["BinlogHistory 核对位置和轮转"]
    H --> P["SchemaVerifier 判断结构适用性和采集窗口"]
    H --> B["SeekTarget 截取 B 之前的前缀并复核目标至 E"]
    B --> T["SubscriptionSession 演进 C 至 B"]
    T --> W["CheckpointStore 工作库增量与原子发布"]
    P --> W
```

四种模式共享事件头、CRC 和物理位置校验。模式不改变原始字节，不向用户暴露配置。字段解码仍由 SchemaDecoder 及 RowDecoder 按实际需要执行。管理入口将单个 GTID 解析为 [GtidIdentifier](src/Binlog/Gtid/GtidIdentifier.php)，精确比较 UUID、可选标签及序号。普通订阅无需为每笔事务构造定位对象。[GtidBoundary](src/Binlog/Gtid/GtidBoundary.php) 保存 B 和 E。前移演进流到 B 时切换到 GTID 模式，只复核目标组，不把 E 写成跳转后的断点。

```mermaid
flowchart TD
    A["固定 H，查找完整 GTID"] --> B{"在允许范围内命中？"}
    B -->|否| C["报告未命中，保留原状态"]
    B -->|是| D["记录 GTID 和 B，按组长度计算 E"]
    D --> E{"E 在 H 内且物理组完整？"}
    E -->|否| X["停止，不发布"]
    E -->|是| F{"操作"}
    F -->|seek 且 C 小于 B| G["第二条流从 C 直接读取，演进至 B，冻结候选状态"]
    G --> H["同一条流继续到 E，仅核对目标，不交付"]
    H --> I{"完整 GTID、组长度及 B、E 一致？"}
    I -->|否| X
    I -->|是| J["发布 B 和候选状态"]
    F -->|seek 且 C 等于 B| K["已验证目标组，返回原断点"]
    F -->|reset| L["重新采集，校验 E 至 P0 及采集窗口"]
    L --> M["发布 E、当前结构及空待决集"]
```

GtidLocator 在查找阶段允许用文件头缩小范围。命中后必须在本文件内完成，排除 STOP、轮转、另一 GTID 和错误终点。支持的物理组尾类型为 QUERY、XID、XA_PREPARE、TRANSACTION_PAYLOAD。后三者提前出现也必须停止。QUERY 可能是组内 DDL，仍以声明长度为准，不要求解析目标 DDL。未提供长度、目标超出 H 或确实未找到报 INVALID_POSITION。损坏的长度编码报 BinlogException，保留驱动异常作为前因。遇到无法判断的历史 QUERY，由 SchemaVerifier 将 SchemaException 转为附文件和下一位置的 BootstrapException。

重置时 E 至 P0 的结构检查与 P0 至 P1 的采集窗口使用不同规则。从 E 直接开始一次有界扫描，必须准确经过 P0 才能切换窗口规则。P1 只作验证，发布时仍用 E。禁止将 H 随新清单向后移动。跳转时，目标之前的确认只写工作库。发布后即使清理失败也不能把已提交的状态报告为失败。锁保留未清理文件的登记，下一次获取锁重试，旧登记未清除时拒绝登记新文件，始终释放锁。

<a id="header-search"></a>

### 8.7 文件头定位、采集并发与轮转发布

[验收范围](RFC.md#recovery-cost)沿用同一源、固定清单和上限 H。到达目标文件后若提前轮转，扫描器在交出该事件前停止。允许真实轮转事件本身恰好到达终点。GTID 定位可以探测文件头或顺序查找。未命中时不为验证 C 补读历史。C < B 时仍由演进流独立复核目标标识和物理边界。相同标识及边界下的内容替换可能无法识别。

```mermaid
flowchart TD
    A["固定允许的文件范围"] --> B{"最新文件头包含目标？"}
    B -->|否| C["扫描最新文件至 H"]
    B -->|是| D["二分寻找第一个包含目标的文件"]
    D --> E["检查其紧邻前一个文件，不能早于允许范围"]
    B -->|未知| F["从新到旧顺序检查"]
    D -->|未知| F
    C --> G{"实际存在完整目标组？"}
    E --> G
    F --> G
    G -->|是| H["返回 完整 GTID、B 和 E"]
    G -->|否| I["报告未命中"]
```

在同一连续日志历史中，[PREVIOUS_GTIDS 表示之前日志的 GTID 集合](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-lifecycle.html)。以完整 UUID、标签、序号检查成员关系。区间按左闭右开解析，完整检查所有标识、范围和尾部后才允许作出肯定或否定判断。未知编码只影响筛选，不得掩盖物理历史错误。顺序检查时 true 排除本文件，false 允许扫完本文件后早停，null 只允许继续按实际事件查找。无需维护持久化索引。

字典查询和 P0、P1 仍由主连接负责。有索引表达到 32 张且已处于协程时，由主连接和至多 3 个临时连接分担 SHOW CREATE TABLE 和可选的[隐式索引探测](#index-probe)。各工作协程独占连接，核对 UUID、数据库、版本及大小写模式，沿用主连接配置和固定会话设置。只共享待处理表序列和按表名存放的结果。完成后按原顺序合并，遇错停止分配，等所有任务退出后传播首个错误。所有辅助查询及关闭均在 P1 之前完成。保留索引次序和显式算法，以便日后切换引擎时正确演进。

```mermaid
flowchart TD
    R["验证到新文件的轮转依据"] --> F["验证格式描述，暂存其结束位置"]
    F --> N{"下一事件"}
    N -->|心跳| N
    N -->|流中断| O["保留旧断点"]
    N -->|PREVIOUS_GTIDS| P["确认集合末尾"]
    N -->|其他物理事件| D["仅确认格式描述末尾"]
    D --> T["按正常流程处理该事件"]
    P --> T2["从下一事件继续"]
```

轮转在同一 SQLite 事务中发布新文件名及文件头结束位置。集合编码无法用于加速查找时，仍检查物理长度、位置和适用的 CRC。仅当有后续物理事件时才知道集合是否缺失。等待期间允许刷新旧文件的已完成批次，不得把它们写到尚未确认的新文件位置。重连从最后持久化的文件及位置直接读取。

<a id="failover"></a>

## 9. GTID Set 与主备切换

[调用契约](RFC.md#failover) · [S163 至 S185](RFC.md#failover-cases) · [V10](RFC.md#failover-workload)

### 9.1 一份断点，一条复制流

默认文件模式保留现有路径。启用 GTID 模式后，订阅仍独占一个 SQLite 文件。配置中的地址代表同一条可信复制历史的不同读取入口。应用或集群管理系统负责选主、隔离旧主、确认候选可以提供完整且顺序一致的变更。CDC 不执行选主、提升、反向同步或双流合并。普通运行期间不连接备用节点，重试前关闭旧复制连接。首次采集可继续使用同一源的并发字典连接。

```mermaid
flowchart TD
    L["固定本次订阅回调与配置，取得锁并加载断点"] --> A["选择本轮地址，连接并核对源端"]
    A -->|无断点且 AUTO| N["采集并验证结构，GTID 模式重建 D0，原子保存起点"]
    N --> F["按当前节点的文件位置直接续读"]
    A -->|已有断点| U{"实际 UUID 与断点相同？"}
    U -->|是| F
    U -->|否| G{"已启用 GTID 且有可信集合 D？"}
    G -->|否| X["停止，保留旧状态"]
    G -->|是| V{"检查候选 E 和 P"}
    V -->|NEXT 选源中且落后，仍有候选| T["关闭候选连接，选择下一地址"]
    T --> A
    V -->|日志缺失或不能继续选源| X
    V -->|通过| D["核对复制会话身份，发送 D"]
    D --> B["从首个未覆盖 GTID 建立本地物理边界"]
    B --> C["按历史结构解码并按确认策略提交"]
    F --> C
    C -->|确认成功| O["继续消费当前节点"]
    O -->|下一个完整组| C
    O -->|传输中断| R
    C -->|源端传输中断| R["关闭连接，丢弃未确认进度，调用 onDisconnect"]
    A -->|传输中断| R
    R -->|RETRY| A
    R -->|NEXT 且仍有候选| T
    R -->|STOP 或拒绝| X
```

图中所有连接阶段的传输异常沿用[重连分类](#reconnect)。每轮尝试都从 SQLite 重载状态。未配置回调或 `NEXT` 已无其他地址时向外传播原传输异常。落后候选耗尽时报告最后已检查的候选与缺失区间。无断点的 RESUME 在连接前报告 `NOT_FOUND`。任何一次已经见到或发布断点后，重试不得退回首次 AUTO。

| 职责 | 设计落点 |
|---|---|
| 地址和决策 | Config 保存主地址和有序 standby。SubscriptionRetry 将布尔值和枚举转为重试当前地址、选择下一候选或放弃。[SubscriptionSources](src/Runtime/SubscriptionSources.php) 维护当前下标和本轮已尝试地址数，仅修改本轮尝试的 Config 副本 |
| 源端核对 | SourceInspector 区分逻辑订阅、配置地址与实际 UUID，核对库、大小写、日志参数、serverId 和集合。选源过程不修改正式断点 |
| 集合运算 | [GtidSet](src/Binlog/Gtid/GtidSet.php) 负责区间合并、差集和包含关系。协议编码与业务比较分开，复用 GtidIdentifier 的标识规则和 PREVIOUS_GTIDS 的读取逻辑 |
| 复制与物理边界 | ReplicationConnection 根据当前尝试选择普通或 GTID dump。[GtidHandoff](src/Binlog/Gtid/GtidHandoff.php) 在首个未覆盖的组头交回连续流。BinlogHistory 只跟踪本连接所属节点的文件与位置，不比较两个节点的文件名和偏移 |
| 交付与确认 | SubscriptionSession 复用结构演进、XA 组装与回调。CheckpointTracker 冻结完整组和集合增量。CheckpointStore 在同一事务发布恢复状态 |

<a id="gtid-baseline"></a>

### 9.2 从 binlog 重建起始 GTID 集合

按 `源事务 UUID + 可选标签` 分组，序号以有序、不重叠的半开区间保存。只合并同一标识下重叠或相邻的区间，不填空洞、不枚举每个序号。文本 `A:1-3:5` 对应 `[1,4)`、`[5,6)`。标签是标识的一部分，8.4 混合集合按 [MySQL GTID 集合编码](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_gtid_set.cc#L1391-L1434)处理。区间数量、长度、结束值和整数溢出必须可验证。用于搜索的未知集合可以放弃加速，用于恢复的集合无法解析时必须停止。

[MySQL 8.4 的状态查询实现](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_source.cc#L1312-L1354)先读取已执行集合，再取得当前日志坐标。设计上不能假定两者之间没有并发提交。若读到的集合只到 100，而文件位置已越过 101，换源时就可能重放 101。

首次 AUTO 和无参 `reset()` 沿用 SourceInspector 的身份与状态查询。MySQL 8.0 用 `SHOW MASTER STATUS`，8.4 用 `SHOW BINARY LOG STATUS`，仅用文件名和下一读取位置确定 P0。无需 `BACKUP_ADMIN`，也不尝试访问 `performance_schema.log_status`。沿用原有字典采集和窗口检查，先固定 P1，避免把集合重建时间计入采集窗口。

```mermaid
flowchart TD
    A["固定源 UUID 和 P0，采集结构并取得 P1"] --> B{"同一文件且位置未回退？"}
    B -->|否| X["放弃本次结果，保留原状态"]
    B -->|是| C{"P0 等于 P1？"}
    C -->|否| W["从 P0 检查采集窗口至 P1"]
    W -->|不安全| X
    C -->|是| H["从 P0 所在文件的位置 4 读取文件头集合"]
    W -->|通过| H
    H --> V{"前序集合可信？"}
    V -->|否| X
    V -->|是| G["逐组验证边界，合入截至 P0 的完整 GTID"]
    G --> T{"恰好到达 P0 且无未结束组？"}
    T -->|否| X
    T -->|是| S["原子保存 P0、D0、结构和空待决集"]
    S -->|失败| X
    S -->|成功| F["返回断点或从 P0 开始正式消费"]
```

**共用的重建规则**　令 T 为指定文件中的下一读取位置。首次建点和无参重置取 T = P0。指定 GTID 重置取 T = 目标组末尾 E。两者复用同一套文件头解析、完整组校验和集合累加逻辑。

1. 复用 [BinlogScanner](src/Runtime/BinlogScanner.php) 的 GTID 模式，在同一 UUID 上用普通 `COM_BINLOG_DUMP` 从目标文件位置 4 开始。按 BinlogHistory 规则检查格式、位置和 CRC。只计算实际物理事件，模拟轮转和心跳不推进位置。
2. 将 [PreviousGtids](src/Binlog/Gtid/PreviousGtids.php) 的区间读取逻辑复用于完整解码。以目标文件的 [PREVIOUS_GTIDS](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-lifecycle.html) 作为初值，合法空集有效。只有文件头时，集合就是初值。头部缺失、截断或编码不可信时停止，不能沿用查找目标时跳过加速的策略，也不回扫更早文件。
3. 对每个普通或带标签的 GTID，复用 GtidLocator 的组长检查和 [GtidBoundary](src/Binlog/Gtid/GtidBoundary.php) 的组尾规则。读到标识时只暂存，确认实际组尾与声明长度相符且不越过 T 后才合入集合。外库、被过滤、空组、DDL、XA 准备和终态按各自 GTID 计入。匿名组、无所属组的业务事件、无法验证组长或 T 落在组中均停止。
4. 到达 T 即结束，不读取从 T 开始的下一组。全过程不解析历史行、不执行历史 DDL、不创建 XA 载荷、不调用业务回调。只保留集合区间和当前组边界，无逐组 SQLite 写入。首次建点时，先关闭窗口检查流，再打开重建流。只有重建流关闭且断点提交成功后才能打开正式流。
5. 首次建点和无参重置只发布 P0 对应的结果。窗口 `[P0, P1)` 内的组和扫描期间新增的组都留给正式流。准备组在 P0 以前、终态在 P0 以后的分支按 `onMissingXa` 处理。指定 GTID 重置另按第 8.3 节验证结构适用性。

**失败与成本**　有界扫描提前收到正常 EOF 按 `HISTORY_MISMATCH` 处理。订阅建点期间的传输故障按 INITIALIZE 决策。发布前重试须丢弃部分集合，重新采集，不能跨尝试拼接结构或进度。发布成功后，恢复时从 SQLite 加载 D，无需再次重建。一次成功建点处理的文件前段为 `P0.position − 4` 字节，另计窗口检查和协议开销。即使只解析 GTID，仍须接收行事件的原始字节。见 [S165](RFC.md#failover-cases) 和 [S181 至 S185](RFC.md#gtid-baseline-cases)。

### 9.3 每次确认时保存什么

v10 在两种模式下使用相同的表定义。`cdc_checkpoint` 继续保存物理位置、源 UUID、库、时间、`last_gtid` 和结构元数据，另记录恢复模式、最后确认的配置地址和规范化的 `gtid_set`。地址只含 host、port，不存口令或证书。文件模式集合为 `NULL`，GTID 模式下空集是有效值。直接续读不重新引入摘要、头尾抽样或文件前缀扫描。

- D 为已提交集合。[GtidProgress](src/Runtime/GtidProgress.php) 在会话内维护 D ∪ Δ，Δ 表示已处理但未落盘的完整组。组头先检查匿名与重复，交付前核对标识，文件与 GTID 两种订阅模式均由 TransactionBoundary 核对声明的结束位置。已完成回调、无需回调或获准跳过缺失 XA 的完整组才进入 Δ。外库、被过滤、空组及回滚都必须覆盖。业务回调抛错不登记该组。
- 到达原确认边界时冻结 `D ∪ Δ`、最后完整位置、事务时间及 GTID。仅在实际提交时序列化集合。与 DDL、XA 准备和终态变化一并写入。保持原批量策略，不因读取单条事件或收到心跳增加 SQLite 写入。普通轮转不添加 GTID。
- SQLite 更新条件核对**原持久化状态**的源 UUID、文件和位置，写入值取本次完成组的真实节点及文件坐标。不能用 B 的 UUID 匹配仍属于 A 的旧记录。提交成功后工作集合即为新的 D。提交失败或断线保留上次完整状态，下游按原始结束段 GTID 去重。
- [XA 准备和终态使用独立 GTID](https://dev.mysql.com/doc/refman/8.4/en/xa-restrictions.html)。跨节点时按 XID 恢复已保存的行、列序和准备 GTID，不能要求两个日志段的文件位置或来源 UUID 一致。终态回调成功后，删除分支和纳入终态 GTID 同时提交。恢复缺失与载荷损坏沿用不同错误路径。

<a id="gtid-handoff"></a>

### 9.4 切换时才检查候选

配置地址首次按主地址、备用列表排序。进程重启优先匹配最后成功确认的地址。`RETRY` 固定当前地址，`NEXT` 选择尚未尝试的地址。先释放上次连接，保留订阅锁。通过 VIP 接入时每次都验证实际 UUID。当前地址健康时，旧主重新上线不触发任何动作。

1. 同 UUID 复用 C 的文件和下一读取位置。缺文件或越界仍报错，不自动绕过。不同 UUID 仅允许已启用集合模式的 `subscribe()` 执行下列步骤。手动重建起点是独立操作。
2. 检查候选 `gtid_mode=ON`、二进制日志、ROW、行镜像等原约束。GTID 模式统一核对记录上游事务的开关。读取候选 UUID、已执行集合 E 和已清理集合 P。先检查 `P − D`，非空时缺少必要日志，停止。再检查 `D − E`，非空时节点落后或历史分叉，记录差集并关闭该连接。只有本轮已获准 `NEXT` 才继续选其他地址，否则向上报告，等待部署方处理。不得把落后节点的 E 写入 D。
3. 正式复制会话再次核对候选 UUID，按 [GTID 自动定位](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-auto-positioning.html) 发送 `COM_BINLOG_DUMP_GTID`。自动定位请求使用空文件名、起始位置 4 和编码后的 D，不携带旧节点文件位置。只让服务器发送未覆盖的组。服务端在检查后清理日志或拒绝集合时保留旧状态，禁止退回普通 dump 猜位置。
4. [MySQL 发送端会省略已有的组](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_binlog_sender.cc#L622-L685)。GTID 流的起始模拟轮转用于取得新文件，格式描述用于选择版本和 CRC。初始阶段允许服务器跳过已覆盖的前段。心跳、文件头和 PREVIOUS_GTIDS 不能证明消费进度。已知前序集合必须包含于 D。收到首个不在 D 中的完整 GTID 事件时，用它的实际物理起点建立候选边界。首组前出现无所属 GTID 的业务事件、位置回退或未验证的轮转均须停止。该事件也要验证长度、位置及 CRC，首组内立即恢复逐事件连续性检查。
5. 只支持已覆盖事务在目标日志中形成有序前段的拓扑。首组后按正常规则校验物理位置、轮转和 GTID 唯一性。再次收到 D 或 Δ 已覆盖的 GTID、匿名组、组内断档或后续无依据的跳跃都停止。不能用心跳补洞。候选端追平时可一直等待，无新组时不发布任何跨节点坐标。

```mermaid
sequenceDiagram
    participant A as 旧节点 A
    participant S as 订阅会话
    participant DB as SQLite
    participant B as 候选 B
    A--xS: 传输中断
    S->>S: 关闭旧流，onDisconnect 选择 NEXT
    S->>DB: 重载 A 的位点、D、结构和待决 XA
    S->>B: 检查身份、E 和 P
    B-->>S: 满足准入条件
    S->>B: COM_BINLOG_DUMP_GTID 携带 D
    B-->>S: 控制包、心跳或尚未完成的组
    Note over S,DB: 此时崩溃仍按 A 的断点恢复
    B-->>S: 完整组结束
    S->>S: 业务处理成功，等待原有确认边界
    S->>DB: 同一事务保存 B 的位置、集合、结构与 XA
    Note over S,DB: 此后可按 B 的物理位置直接续读
```

切换期间，运行态的已处理位置属于当前会话，持久化位置仍可能属于旧节点。两者要携带各自的源 UUID，跨节点不按偏移计算积压。原有同源位置顺序约束仅在 UUID 相同时适用。切换成功前断线，下一轮仍以 SQLite 的 D 为准。恢复窗口内允许重放未确认回调，不承诺下游恰好一次。

### 9.5 与管理操作的交叉约束

下文沿用第 8 节的位置符号，B 和 E 分别表示目标组的起点与终点。

- `seekToGtid()` 从 C 的 D 开始，在跳转工作库内按 `[C,B)` 合入每个完整组。目标组复核到 E 时不得把目标加入候选集合。工作库省略普通 DML 位点写入时仍累积集合增量。发布 B 时原子替换，C 等于 B 时集合不变。
- `reset(afterGtid)` 在定位目标文件时按[共用重建规则](#gtid-baseline)同步累加至 E，复用定位时从文件头开始的扫描，不再为集合重读目标文件。各候选文件分别以自身文件头初始化，只保留命中目标的结果。后续从 E 到 P1 的结构检查不再增加集合。
- 独立 `initialize(RESUME)`、`syncSchema()`、只读入口及基于原断点的跳转只使用已确认的源。`forgetPendingXa()` 只移除对应分支，`vacuum()` 只整理 SQLite。都不能借管理操作推断新节点的坐标。

### 9.6 实现与验证顺序

1. 集合解析、区间运算、8.0 和 8.4 编码往返、文件头与完整组重建、本地原子确认。覆盖 S163 至 S166、S172 至 S176 和 S181 至 S185 的本地部分。
2. 先在同一隔离实例验证 GTID dump 的控制包、过滤和首个完整组，再接入候选选择、单路切换及崩溃恢复。覆盖 S167 至 S180。默认文件模式回归 S28、S109、S110、S121 至 S130 和 S159。
3. 在隔离主备拓扑执行 V10。先用现有权限测量首次建点与同源恢复的读取量，再记录正常阶段备用节点连接数、检测到切换的时间、首笔回调时间、首次持久化时间和 GTID 对账结果。[V06](RFC.md#special-event-workload) 单独验证特殊事件的结构检查，不作为主备切换的开发前置条件。

<a id="refactoring"></a>

## 10. 内部职责和状态传递

[验收 S198 至 S209](RFC.md#refactor-cases)。四批重构当时保持公开方法和 v9 数据格式。以下为启动和确认路径的内部划分。

```mermaid
flowchart TD
    A["MysqlCdc 固定配置和回调并持锁"] --> R["SubscriptionRunner 控制停止、重试和候选"]
    R --> B["Bootstrap 区分启动和恢复"]
    B --> I["SourceInspector 检查身份及日志条件"]
    I -->|首次建点| S["SnapshotBuilder 采集结构"]
    S --> V["SchemaVerifier 检查采集窗口"]
    V --> W["按模式建立 GTID 基线并保存初始快照"]
    I -->|恢复| Q["核对同源位置或候选 GTID 集合"]
    Q --> P["StreamStart 返回已验证起点"]
    W --> P
    P --> H{"跨 UUID？"}
    H -->|是| G["GtidHandoff 定位首个新组"]
    H -->|否| F["从文件位点直接续读"]
    G --> T["SubscriptionSession 验证连续性并串行交付"]
    F --> T
    T --> C["CheckpointTracker 冻结旧位置与新进度"]
    C --> D["CheckpointStore 开启一次 SQLite 事务"]
    D --> E["按需写入 SchemaStore 或 XaStore"]
    E --> Z["核对旧位置、写入进度并提交"]
```

1. **进度和快照。** BinlogPosition 描述物理边界。[CheckpointProgress](src/CheckpointProgress.php) 在确认时冻结新位置、结束时间、最近 GTID、集合文本及地址。SQLite 始终用旧 UUID、文件和位置作更新条件。[StartupSnapshot](src/StartupSnapshot.php) 保存已验证的库表映射和已解析集合。切换起始坐标复用两者，结构演进及 GTID 增量各自使用写时复制的工作对象。GtidProgress 在回调前核对当前组标识，在交付成功、无需交付或明确授权跳过后才将该组计入工作集合。任何未确认状态都不回写启动快照。
2. **启动。** SourceInspector 负责元数据查询和准入，SchemaVerifier 只验证事件和范围。SnapshotBuilder 复用 SchemaSnapshotReader，先验证窗口，再建立起始集合。[Bootstrap](src/Runtime/Bootstrap.php) 分开处理已有断点、建点、重置与同步结构。拉流入口用 [StreamStart](src/Runtime/StreamStart.php) 区分断点来源和当前节点。管理操作和只读流不选择候选。
3. **订阅。** 一次 subscribe 固定配置和注册，SubscriptionRunner 在各次尝试之间保留监控、选源和重试状态。收到停止请求后不再开始下一轮。协议适配层识别传输故障，SubscriptionRetry 取得重连决策。SubscriptionSources 只维护地址顺序。候选检查结束、连接下一节点及正式拉流前都观察停止状态。每次尝试有独立的历史和组装状态。GtidHandoff 只需日志历史和停止判定，与常规恢复共用轮转和文件相邻关系判断。只有自动定位的已覆盖前段允许跳跃。
4. **存储。** CheckpointStore 独占正式 SQLite 事务。[SchemaStore](src/Storage/SchemaStore.php) 管理表定义、库元数据及增量变化。[SeekWorkspace](src/Storage/SeekWorkspace.php) 管理 ATTACH、继承和合并，正式库在一次事务中核对旧位置并发布。XaStore 在解码块时记录首个不完整镜像，先完成整段校验再报告镜像错误。超过缓存阈值时，先写出此前留在内存的事件，再直接复制触发溢出的块和后续已校验块。回调开始时不持有 SQLite 写事务，事件集合脱离数据库仍能正反向遍历。

<a id="seek-cost"></a>

## 11. 跳转路径与订阅状态的职责

[验收 S210 至 S218](RFC.md#seek-cost-cases)。跳转重构时保留公开 API、正式 SQLite v9、单订阅锁及事务确认时机。

### 11.1 第一批 · 单向读取与 DDL 范围

```mermaid
flowchart TD
    A["BinlogScanner 截止于 E"] --> H["BinlogHistory 验证位置和轮转，提供文件归属"]
    H --> B{"SeekTarget 已到目标 B？"}
    B -->|否| D["SchemaDecoder 演进前缀"]
    D --> T["SubscriptionSession 处理完整事务"]
    B -->|是| V["复核目标 GTID、长度及组尾 E"]
    V -->|成功| P["发布 B 和目标之前的状态"]
    V -->|失败| X["放弃工作库"]
```

定位仍按原有规则执行。第二条流由历史层先校验，再按文件和位置截取前缀。目标组由同一历史流核对物理连续性，边界对象只复核组身份、长度和终点。前缀迭代完毕才可发布。心跳不能充当物理边界。普通订阅与只读流保持原有迭代行为。

[DdlScope](src/Binlog/DdlScope.php) 只依赖 SchemaContext 和已分类的语句。采集检查与运行时共用默认库、显式库、字符集、跨库及多对象过滤规则。范围检查不需要 Table 或 StartupSnapshot。运行时保留原语句单表属性，再按范围演进，级联外键与 EXCHANGE 对端结构仍在 SubscriptionSchema 检查。

### 11.2 第二批 · 工作库按需写入

工作库继承正式库的起点，独立记录 XA 增量与删除标记。没有相关 DDL 时复用原结构，不读取工作库的全量结构，不改写正式表定义。首次相关 DDL 在自身写事务内从原库复制有序定义，再应用变更。后续 DDL 复用这份结构。以工作库是否已经建立结构表区分未变化与清空全部表。发布仍先核对旧 UUID、文件、位置，按需替换结构，并在同一个正式库事务中合并 XA 和进度。

跳转和订阅共用 XA 分支来源选择、限额、块解码、计数、摘要和镜像验证。仅正式交付需要恢复事件集合。跳转遇到终态只保留结束段，验证后按 XID 清理。准备段仍按原缓存策略保留，缺失授权和零事件准备段分别处理。

### 11.3 第三批 · 连接归因与状态

协议层按异常对象标记实际建连失败，集中维护驱动错误码、异常类型与 I/O 前缀规则。连接、采集和有限扫描不接收重试决策对象。SubscriptionRetry 只在源端访问边界登记故障并解释用户决策，传递原始异常。SubscriptionMonitor 独占阶段、时间、次数、跟踪器和退回落盘位置的更新，暴露只读快照。工作连接不切换主会话状态。不添加错误调用顺序检查。

正式进度由 CheckpointTracker 冻结，或由已验证的 Checkpoint 提取。仅从 Transaction 构造文件模式进度的辅助逻辑放在测试目录。

<a id="access-design"></a>

## 12. 事务读取与运行编排

验收见 [S219 至 S226](RFC.md#access-cases)。本节沿用第 11 节的发布协议和错误归因。

### 12.1 第一批 · 按块读取与标识转换

[EventFile](src/Buffer/EventFile.php) 复用首尾长度定位块。下标读取记录最近解码块的首下标、起止字节位置和事件列表。命中时直接取值，未命中按目标下标到文件头、尾及缓存相邻边界的事件数选择方向。逐块核验长度和载荷，成功后替换缓存。每个迭代器保留自己的字节位置，顺序读、逆向读和 XA 原块校验不移动下标游标。只有下标读取增加一块常驻开销，不承诺随机访问为常数时间。匿名文件随最后引用释放。

普通和带标签的组头已由协议层验证。[GtidIdentifier](src/Binlog/Gtid/GtidIdentifier.php) 直接使用 sid、tag 和 gno，供 GtidProgress、GtidBaseline、GtidHandoff 共用。外部指定的 GTID、持久化文本和集合文本仍走文本解析。

### 12.2 第二批 · 消费目的与工作库

```mermaid
flowchart TD
    S[SubscriptionSession.subscribe] --> M{ConsumptionMode}
    T[SubscriptionSession.seek] --> M
    M -->|SUBSCRIBE| A[收集普通行并按批次确认]
    M -->|SEEK| B[校验普通行并保留目标前进度]
    A --> X[XA 结束段]
    B --> X
    X --> L[先查本地头，再由工作库查未删除的继承头]
    L --> V[读取同源块并完整校验]
    V -->|提供 EventBuffer| D[组装交付集合]
    V -->|无 EventBuffer| E[保留结束段]
```

运行层调用 subscribe 或 seek 入口时选择消费目的，向事务组装器只传递是否收集普通行。两种模式都校验完整日志、应用 DDL、保存 XA PREPARE。CheckpointTracker 根据消费目的决定是否累计普通批次。XA 终态由会话决定是否提供缓冲区，XaStore 始终检查限额、分块顺序、摘要和镜像。只有完整通过后才可交付或清理分支。

CheckpointStore 持有可选的 SeekWorkspace。它与工作库写连接同寿命，管理继承视图、删除标记、重复准备检查及首次结构复制。先检查本地记录，命中后即使块损坏也不能回退查询旧分支。结束继承分支后其标记保留到发布，允许 XID 在本地重用。写入仍由 CheckpointStore 统一控制事务。

### 12.3 第三批 · 目录与连接

- 组件接口和抽象类统一放在 [AbstractInterface](src/AbstractInterface)，接口采用 XxxInterface，抽象类采用 AbstractXxx。事件体实现 [EventDataInterface](src/AbstractInterface/EventDataInterface.php)，解析后的 DDL 实现 [DdlStatementInterface](src/AbstractInterface/DdlStatementInterface.php)。具体实现随所属模块存放。PHPUnit 基类沿用测试目录和命名。
- Runtime 组织启动、消费、跟踪、重试、有限扫描和 GTID 定位。BinlogScanner 与 GtidLocator 同属运行层，Protocol 可使用 Binlog 解码，Binlog 不依赖 Protocol、Runtime 和 Storage。
- Buffer 管理事件估算、编解码、内存与文件。Storage 管理 SQLite、订阅锁及工作库。两者共用事件块格式。跨层共享的 StartupSnapshot、CheckpointProgress、TransactionLimits 和 ServerVersion 保留在根目录。
- 主查询和并行采集复用同一段查询连接管理逻辑，独立建连并在 finally 关闭。工作连接只标记自身异常，不覆盖主连接阶段。ReplicationConnection 独立控制复制会话，继续复用 TransportFailure。

BinlogHistory 对当前物理事件返回可确认的文件头位置。当前同步逐条处理，先校验 PREVIOUS_GTIDS，再确认文件头。缺少集合时保留紧随其后的第一条业务事件，心跳仅允许刷新旧文件已完成批次。

<a id="metrics-design"></a>

## 13. 事务时间和订阅指标

[公开契约](RFC.md#metrics) · [验收 S227 至 S235](RFC.md#metrics-cases)

### 13.1 组头与组尾

普通与匿名 GTID 的逻辑时钟之后是可选的 7 字节小端时间，最高位表示另有 7 字节原始时间。解析时去掉标志，事务长度字段从实际时间段之后读取。带标签格式按字段 6、7、8 读取当前节点时间、可选原始时间和长度。省略原始时间表示与当前节点相同。编码依据见 MySQL 的[普通组头](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/control_events.cpp)与[带标签字段定义](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/control_events.h)。

TransactionAssembler 在组头暂存时钟和时间，组尾交出元数据后清空。Transaction 以物理跨度计算字节。XA 恢复只补入历史事件和准备 GTID，继续使用终态元数据。时间字段不写入 XA 事件块。

### 13.2 统计边界

```mermaid
flowchart TD
    R[正式复制流] -->|物理事件| N[累计事件与原始字节]
    R -->|心跳| H[更新活动时间并检查批次期限]
    N --> T[完整组装并按需恢复 XA]
    T -->|需要交付| C[同步业务回调]
    C -->|正常返回| D[累计交付组及行，记录回调耗时]
    D --> P[记录组进度]
    T -->|无需交付| P
    P -->|需要确认| W[位点写入成功后记录耗时]
    P -->|批次未满| F[处理完成，采样延迟及文件使用]
    W --> F
    H -->|到期| B[仅刷新完整批次及写入耗时]
```

SubscriptionRetry 在复制流入口按原始长度计量，换源交还已读事件时不二次计量。物理计量与重连失败次数的重置规则相互独立。SubscriptionSession 在业务回调返回后按集合数量减 DDL 数量取得交付行数。CheckpointTracker 在统一写入路径测量 advance，覆盖轮转、合并、尾部刷新和 XA 等即时确认。耗时用单调时钟，只有成功返回才发布。回调耗时不包含 XA 恢复和 SQLite 写入。

SubscriptionMonitor 在 record 成功后用同一次本地墙钟采样更新最后处理时间和延迟。延迟比较原始提交与本地完成，包含上游复制和当前处理所花时间。零值、无时间字段、首笔尚未完成时保持未知。处理时间和源时间分别保留秒单位以兼容既有语义。状态采样不触发查询、刷新或额外定时器，监控只保存标量和当前进度跟踪器。每次显式订阅新建监控，断线释放跟踪器，保留最近成功采样及累计工作量。指标不参与断点恢复或重试决策。

<a id="extended-design"></a>

## 14. 表匹配、跳转与扩展事件

[公开契约](RFC.md#extended) · [验收 S236 至 S247](RFC.md#extended-cases)

```mermaid
flowchart TD
    A[物理事件与 CRC] --> B[BinlogHistory 连续性与跳转边界]
    B --> C{事务载荷}
    C -->|普通| D[逻辑事件]
    C -->|压缩| E[按块解压、重组内部事件]
    E --> D
    D --> F[SchemaDecoder 与采集窗口检查]
    F --> G[TABLE_MAP 按表匹配]
    G --> H[RowDecoder 还原 JSON]
    H --> I[TransactionAssembler]
    I --> J[正常交付或跳转演进]
    J --> K[以物理组末尾确认]
```

1. SubscriptionSchema 只向 TableFilter 询问表名选择，行映射沿用当前语句的表 ID 缓存。过滤发生在库范围判断之后、创建 RowDecoder 之前。只读和消费入口从相同配置构建规则。
2. Seek 负责在同源已确认位置和固定日志上限之间演进。GTID 先定位再复核。文件跳转已知目标起点，沿原流读至组头，复用组长度和组尾验证，匿名头不构造虚假标识。目标组只读边界，不执行它的 DDL。只有前缀完整、目标有效才发布工作库。位置相同直接返回。
3. 原始读取与指标保留外层事件。历史连续性检查之后才展开载荷。依据 [MySQL 载荷头](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/codecs/binary.cpp) 读取长度编码字段。扩展只返回解压数据，按 [RFC 8878](https://datatracker.ietf.org/doc/html/rfc8878) 逐块输入 ZSTD 帧，检查最后一块、校验尾、帧长及可选的展开总量。按内部事件长度切包，内部不重复扣除 CRC。只有终态可结束载荷，校验通过才向组装器提交末事件。定位和集合扫描按外层长度认定组尾，采集窗口检查内部 QUERY。协议解压与匿名事件缓存各自独立。
4. [PARTIAL_UPDATE_ROWS](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_record.cc) 按 UPDATE 读取两侧列位图。每行后镜像先读选项和按全表 JSON 列排序的差异位图，再读 NULL 位图。保留 JSON 容器类型和标量文本，在历史文档上逐条应用 [Json_diff_vector](https://github.com/mysql/mysql-server/blob/8.4/sql-common/json_diff.cc) 路径操作，禁止经 PHP 浮点转换定点数。普通 JSON 不需要构造可变树。
5. 兼容性套件通过现有公开 API 和独立写入连接检验真实日志。用标记事务界定停止位置，回调返回后重开 SQLite 核对结构。不在运行时识别工具、不改写工具 SQL、不新增测试专用业务接口。

<a id="handoff-payload"></a>

### 换源和压缩事务的处理边界

**第一批，换源进度。** [MySQL 发送端](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_binlog_sender.cc#L575-L635) 跳过已覆盖组时也可能发送心跳。SubscriptionRetry 在真实输入流上记录心跳和物理统计，沿用 S231 的计量口径。GtidHandoff 负责验证换源前缀。交回连续流时显式进入 SUBSCRIBE，避免按事件类型推断换源是否完成。断线只由传输层异常触发。订阅层成功处理第一个完整组后重置失败次数与选源轮次，包含空组和获准跳过的 XA 终态。这个时点独立于 SQLite 的批量提交，不增加写入。见 [S260 至 S262](RFC.md#handoff-payload)。

```mermaid
flowchart TD
    A[候选复制流] --> B[INITIALIZE 校验前缀]
    B -->|轮转、文件头或心跳| B
    B -->|首个未覆盖 GTID| C[SUBSCRIBE 处理首组]
    C -->|组未完成| C
    B -->|断线| D[保留本轮访问记录并累计失败]
    C -->|断线| D
    C -->|成功处理| E[重置失败次数和选源轮次]
    E --> F[继续按原策略消费并确认]
```

**第二批，载荷校验。** SCHEMA 和 FULL 共用组头解码及 TransactionPayload。组头有 transactionLength 时核对组头到外层载荷末尾的物理跨度。载荷字段 1 对应载荷体字节数，字段 3 是[可选的展开长度](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/codecs/binary.cpp#L66-L75)。存在时逐块扣减并在结尾核对，缺失时仍按实际流结束判断最后一个事件。前瞻一个非空块，跳过空输出并等帧尾检查通过。共用内部事件类型、QUERY 控制语句和组尾检查。完整事务组装仍负责 XA 分支匹配、DDL 和行语义，采集扫描无需构造业务事务。见 [S263 至 S265](RFC.md#handoff-payload)。

**第三批，资源与兼容性。** 读齐内部事件头的 19 字节即检查单事件长度，在继续拼接和解码前执行 maxInnerEventBytes。保留原有物理限额、文件阈值和业务事件数口径。数组 INSERT 依 [MySQL 数组路径规则](https://github.com/mysql/mysql-server/blob/8.4/sql-common/json_path.h#L103-L106) 将越界位置落在头部或尾部，替换、删除及路径遍历要求目标存在。按连接自身 VERSION() 在 8.0.26 切换复制变量名称。复制会话在同一次查询中核对 UUID、版本及全局校验算法，再设置对应的校验算法和心跳周期，无额外查询。见 [S266 至 S269](RFC.md#handoff-payload)。

<a id="lifecycle"></a>

## 15. 消费顺序和资源生命周期

[验收 S248 至 S259](RFC.md#lifecycle-cases)。每个订阅独占回调、锁和监控。每次连接独立创建历史校验、解码、事务组装和进度状态，重连从已持久化快照重新建立。

### 15.1 单个物理事件驱动

```mermaid
flowchart TD
    A[接收物理事件并检查 CRC] --> B[BinlogHistory 检查连续性]
    B --> C{在跳转目标之前或正常订阅}
    C -->|否| D[只验证目标边界]
    C -->|是| E[检查组物理字节和 GTID]
    E --> F[按本次返回的边界确认文件头]
    F --> G{压缩载荷}
    G -->|是| H[逐个展开并验证帧尾]
    G -->|否| I[按逻辑事件演进结构和组装]
    H --> I
    I --> J{事务完整}
    J -->|否| K[只允许刷新已完成批次]
    J -->|是| L[核对组尾并处理事务]
```

文件头确认与触发它的物理事件一起处理。无集合时第一笔事务不得丢失，有集合则先核对覆盖范围。心跳不计字节。仅组头、物理组尾及完整事务参与进度检查，压缩内部事件没有独立位置。物理上限在展开前检查，已接收单包的内存仍由协议层承担。采集窗口和只读流复用同一展开逻辑，继续各自判断允许的事件。普通事件直接调用处理方法，单行临时变量和已完成事务应在请求下一条日志前释放。

### 15.2 语句与缓存

StatementContext 从 ROWS_QUERY 或 TABLE_MAP 开始，维护来源、表 ID、列名及解码器，保留被过滤的 ID。STMT_END_F 即使出现在过滤表上也结束语句。QUERY、组边界和切换文件时清空。读取行和事务组装共用映射，跳转仍验证行、计数，只为 XA 收集行。

```mermaid
flowchart LR
    Q[语句 A 来源 SQL] --> B[首块保存原文与行]
    B --> C[续块引用 A]
    C --> D[续块引用 A 并开始 B]
    D --> E[后续行引用 B]
    B --> F[匿名文件按偏移读取]
    B --> S[XA 按序号恢复]
```

同一语句共用一个只读来源对象，两个文本相同的语句仍是独立对象。内存估算按语句计一次原文，块目标按行开销和新增来源估算，续块不重复计费。只保存命中行需要的来源。块内 SQL 按序编号，跨块只允许延续上一块末行的来源。XA v6 按序读取时只保留最后一个来源，逐块校验，恢复至文件时沿用原始块。匿名文件额外保存可直接定位来源的偏移，支持冷启动倒序及下标访问，避免全事务字典和逐块回溯。事件集合持有文件，用户保留集合时不提前关闭。SQLite 断点格式为 v10，开发期不迁移旧 XA 载荷。

### 15.3 完整事务的处理

TransactionMetadata 只记录日志组来源、跨度、时间及依赖。Transaction 保留状态、XA 标识、事件集合和原有访问方法。恢复准备段复用终态元数据。会话依次处理 XA、按需回调、确认。仅明确授权的缺失分支走单独确认入口，保留处理计数且不删除分支。正常零行终态仍删除分支。回调异常直接退出，正常停止只刷新完整组。DDL、XA 和位点的写入仍由 CheckpointStore 原子完成。

局部 JSON 的旧镜像先保留指向原始报文的读取游标，读取差异位图后按列选择普通文本解码或构建可修改容器。逐行释放旧树，保留 SQL NULL、JSON null 和定点文本的区别。

<a id="ddl-defaults"></a>

## 16. 语句默认值与消费边界

[对应验收场景 S270 至 S279](RFC.md#ddl-default-cases)

### 16.1 逐条构建结构（S270 至 S275）

```mermaid
flowchart TD
    Q[QUERY] --> P[按版本和 SQL Mode 解析语句]
    Q --> D[提取本条 DdlDefaults]
    P --> A[SchemaApplier]
    D --> A
    A --> T[TableEditor 排列最终列序]
    T --> R[确定首个时间戳的隐式属性]
    R --> C[发布 Table 和位点]
```

SchemaContext 负责名称和库上下文。Binlog 层解析状态码 18 和 16，分别提供 utf8mb4 默认排序规则和 explicit_defaults_for_timestamp。不能用连接或服务器排序规则代替。只向结构构建传入本条 DdlDefaults，不跨事件缓存。显式 COLLATE、显式字符集对应的默认值、继承父级按此顺序选择。

ColumnDefinition 区分未声明 DEFAULT 与显式常量。关闭显式时间戳规则时，未指定 NULL 的 TIMESTAMP 默认不可空。TableEditor 在确定 FIRST、AFTER 后只检查第一个 TIMESTAMP，即使它不符合自动更新条件也结束查找。新定义的非空、非生成、无显式默认值和自动更新属性的首列才补齐自动初始化与更新，保留精度。旧列沿用快照已确定的属性。SQLite 继续保存解析结果。Event 对外列名列表统一为字符串。

### 16.2 两个消费入口（S276、S277）

```mermaid
flowchart TD
    A[SubscriptionRunner] --> B[SubscriptionSession.subscribe]
    C[Seek] --> D[SubscriptionSession.seek]
    B --> E[共享消费循环]
    D --> E
    E --> F[结构演进与 XA 处理]
    F --> G{消费目的}
    G -->|订阅| H[回调后登记进度]
    G -->|跳转| I[仅登记工作库进度]
```

Runner 持有连接、换源和重试决策，传入 StreamStart 的原断点与实际读取快照。订阅使用 SubscriptionOptions 的回调，首组成功处理后才通知重试器。Seek 限定扫描范围并最终发布工作库。两条路径共享物理连续性、资源限制、完整事务组装和异常退出语义，跳转无法传入业务回调。

### 16.3 校验分层（S278、S279）

EventDecoder 在模式分流前校验 XID 固定长度，扣除实际校验尾。未展开的载荷保持物理扫描。HEADER、GTID 不解析 QUERY 文本，GtidBoundary 保留物理边界职责。SCHEMA 与 FULL 共用 [TransactionBoundary](src/Binlog/Transaction/TransactionBoundary.php) 核对普通事务和 XA 分支。结构扫描额外检查视图变更和采集窗口，订阅及跳转由 TransactionAssembler 组装业务事务。

<a id="boundary-design"></a>

## 17. 数据库默认值、统一事务边界和展开预算

[验收 S280 至 S291](RFC.md#boundary-cases) 补充第 16 节。非零 SRID SQL 和时间戳定位按 [RFC 待决事项](RFC.md#open) 保留。

### 17.1 数据库默认值

用隔离的 MySQL 8.0、8.4 查询 INFORMATION_SCHEMA.COLLATIONS，按 ID 合并名称并核对冲突。运行时离线映射。QUERY 中的 serverCollation 和 utf8mb4Collation 互相独立。前者仅在实际创建库且未指定字符集或排序规则时使用。后者只参与显式选择 utf8mb4 且无 COLLATE 的定义。独立 DDL 调用用 DdlDefaults 提供名称。快照继续保存确定后的名称，无需恢复会话或读取当前库。

### 17.2 事务边界

```mermaid
flowchart TD
    P[物理事件与连续性] --> U[按需展开载荷]
    U --> B[TransactionBoundary 逐事件判定]
    B --> V[SchemaVerifier 核对结构窗口]
    B --> R[rows 逐行映射]
    B --> A[TransactionAssembler 收集事件及元数据]
    A --> C[交付或跳转演进]
    C --> G[确认位点和 GTID 集合]
```

每条完整流只维护一个事务阶段。IDLE 接受组头或无组头的独立语句，GROUP 等待独立语句、BEGIN 或 XA START。ACTIVE 内允许事务内 DDL、保存点和行事件，XID、COMMIT 或 ROLLBACK 闭合。XA_ACTIVE 经匹配的 XA END 转为 XA_ENDED，只能由匹配的 PREPARE（含单阶段）或直接回滚闭合。独立 XA 终态仍由存储层取回准备段。物理组结束和业务事务可交付分开判断。

对有声明长度的组按物理位置核对。载荷内所有事件共享外层位置，使用 payloadLast 判断是否恰在最后闭合。P0、自然读完的 P1、下一组头和轮转不能切断活动组。用户主动停止不强制扫描剩余流。SchemaVerifier 复用状态转换，另行约束采集期间的事件和视图变更。GTID 集合的重复、匿名及缺口检查仍由 GtidProgress 负责。原始事件和纯物理定位保持轻量，独立字段片段不要求完整组。

### 17.3 资源和配置

TransactionLimits 在载荷头读完后检查声明展开量，在每个非空解压块进入前瞻缓存前检查实际累计量。未压缩的原样载荷沿用相同规则。计数在每个载荷内独立，单事件大小在内部事件头读齐时校验。进入解压前仍优先检查物理事务限制。配置通过已有值对象冻结。Binlog 下的 Transaction 负责事务、语句及 XA 状态，Payload 负责帧和内部事件流，Gtid 负责标识、集合与物理定位。

<a id="contract-design"></a>

## 18. 名称、异常与消费确认

[验收 S292 至 S301](RFC.md#contract-cases) 补充第 17 节。

### 18.1 统一排序规则名称

Charset 根据显式 COLLATE、字符集和继承关系选出实际使用的值。Collation::name 将选中的数字编号映射为名称，将字符串转小写并把 utf8_ 前缀转换为 utf8mb3_。字符集匹配仍由 Charset 判定。DdlDefaults 保留原始值，未选中的默认值无需查询或校验。结构快照只保存确定后的名称。

### 18.2 根据失败原因保留异常类型

普通组和载荷组通过 [GroupLength](src/Binlog/GroupLength.php) 共用声明结束位置的计算与校验。纯定位只核对物理形态及定位范围，保留 INVALID_POSITION 的原有语义。载荷展开前先核对外层结束位置，内部各事件共享该位置，按 payloadLast 检查终态。普通流由 TransactionBoundary 逐事件核对，缺少长度时只按事务语义判断。

```mermaid
flowchart TD
    A[扫描或消费] --> B{物理位置和声明跨度一致}
    B -->|否| C[CheckpointException · HISTORY_MISMATCH]
    B -->|是| D{事件编码和事务顺序有效}
    D -->|否| E[BinlogException]
    D -->|是| F{结构采集窗口可用}
    F -->|否| G[BootstrapException]
    F -->|是或无需采集| H[继续处理]
```

SchemaVerifier 只将采集窗口限制及结构适用性失败归入 BootstrapException。完整事件本身违反顺序时保留 BinlogException。扫描恰在 P0、P1 切开活动组时，由窗口检查报告 BootstrapException。补充位置时保留原始异常链。限额和历史错误直接向上传递，均不触发断线重试。

### 18.3 单库单连接与配置装配

一个实例在调用方当前执行流程内顺序消费一条复制流，重连先释放旧连接。采集和检查所用查询连接不参与持续消费。多库并行、调度和下游批处理由调用方负责。组件不启动消费定时器、后台协程或额外保活连接。

[SubscriptionSession::fromConfig](src/Runtime/SubscriptionSession.php) 使用具名参数装配已有值对象。[BufferOptions](src/Buffer/BufferOptions.php) 统一读取缓存阈值和目录，CheckpointTracker 独占批次计数和刷新期限。重连复用订阅配置并重新建立会话。消费循环通过事件和源端心跳检查时间，不在业务回调执行中刷新当前事务。

```mermaid
flowchart TD
    A[一笔待交付事务] --> B[同步业务回调]
    B -->|异常| C[停止并保留已落盘断点]
    B -->|正常返回| D[登记已处理位置]
    D --> E{达到数量或期限，或需立即确认}
    E -->|是| F[SQLite 原子提交]
    E -->|否| G[继续读取]
    F --> G
```

调用方在回调返回前完成可靠交付。SQLite 只合并已处理的进度，DDL、XA、轮转及正常停止均可提前刷新。下游已成功但本地尚未持久化时可能重放，去重由调用方处理。没有下游批量回调、单独 ACK 或 onBeforeFlush。

<a id="member-and-layout"></a>

## 字段原值、完整流边界和 SQL 结构复用

对应 [S302 至 S309](RFC.md#member-cases)。

```mermaid
flowchart TD
    A[TABLE_MAP 与历史 Table] --> B[Layout 校验]
    B --> C[RowDecoder]
    C --> D[展示镜像与成员原值]
    D --> E[Event]
    E --> F[文件缓存及 XA v6]
    F --> G[恢复事件]
    G --> H[变更判断与 SQL]
    E --> H
    E --> I[交换镜像及原值]
    I --> H
    J[按 Table 缓存候选键和可写列] --> H
```

1. **保留原值**　只对实际记录且非 NULL 的 ENUM 和 SET 附带前后序号或无符号位图。行解码按物理序号记录，StatementContext 与展示镜像一起映射列名。getBefore 和 getAfter 仍返回原有标量数组。变更检测同时比较两侧原值。定位取 before，赋值取 after。ENUM 0 无法保证写回，拒绝生成。逆向事件交换两侧，EventCodec 同时估算、编码和恢复，文件与 XA 共用。没有成员列时不构造逐字段对象。
2. **统一判定**　普通字符列和 ENUM、SET 各自按类别计数。复用 Collation 规范化已提供的编号，二进制列使用 binary，冲突在创建 RowDecoder 前拒绝。没有元数据时不查当前库。TransactionBoundary 在完整流内记录本组是否实际演进订阅结构，组尾统一拒绝含结构变化的普通回滚。rows 仍逐行返回，不缓存整笔事务。只提供片段的独立 decode 保持原契约。
3. **SQL 复用**　SQL 模块以 WeakMap 按不可变 Table 身份惰性缓存结构信息。值只引用列和候选列表，不引用表、事件或镜像。主键优先，每行依据 before 重新选择完整候选。DDL 产生新 Table 后自然隔离。未调用 toSql 的消费者无额外建表开销。

**外键索引**　默认关闭[临时表探测](#index-probe)。[两版 InnoDB 实测](RFC.md#member-results)表明，STATISTICS 和 SHOW CREATE 无法区分自动建立的索引与显式同名索引。LIKE 复制和 DROP FOREIGN KEY 后仍可能触发自动替换。连续 DDL 已知的隐式来源随 SQLite 快照保存。仅从字典初始化时保留已有索引，不按约束名或当前外键列表推断来源。此时后续新增覆盖索引可能导致普通索引清单与源库不同。可在采集时用空副本验证，沿用已有的 implicitIndexes。

**独立进程查询**　轻量级断点查询保留待决。运行态查询沿用 getState()，不为此增加定时器、后台连接或 SQLite 轮询。

<a id="index-probe"></a>

## 初始化时探测隐式索引

对应 [S310 至 S316](RFC.md#index-probe-cases)。Config 的 detectImplicitIndexes 默认 false。SnapshotBuilder 只将选项传给 SchemaSnapshotReader，不交给订阅会话或 SchemaRepository。字典与 SHOW CREATE 确定索引定义、顺序和算法后，逐表调用 ImplicitIndexDetector。每项工作沿用当前采集连接，不能在另一会话操作临时表。

```mermaid
flowchart TD
    A[P0 与数据字典] --> B[按表核对 SHOW CREATE]
    B --> C{开启且有候选}
    C -->|否| H[合并有序表定义]
    C -->|是| D[创建空临时副本并核对原索引]
    D --> E[按列序批量添加唯一探测键]
    E --> F[核对 SHOW INDEX 并记录消失的候选]
    F --> G[删除会话临时表]
    G -->|还有批次| D
    G -->|完成| H
    H --> I[P1 和原有采集窗口校验]
    I --> J[按原子发布规则写入 SQLite]
```

- 仅探测全部成员都是完整升序普通列的非唯一 BTREE 候选，不依赖当前是否有外键。LIKE 复制、删除约束后仍可能留有自动生成的索引。按有序列去重，使用随机临时表名与探测键名，标识符按 MySQL 规则引用。副本为空，添加同列 UNIQUE 可覆盖原键，无需复制行或重建外键。优先每表一次 ALTER，按 64 减原索引数保守分批。
- 每批以原表重新创建副本。ALTER 前核对原索引清单，之后验证探测键为预期的完整唯一键。原候选被覆盖而消失时标记隐式，显式键应保留。结果按原索引顺序输出，原表结构只增加 implicitIndexes。持久化沿用[当前结构格式](#key-parts)。
- 仅对成功创建的临时表执行 DROP TEMPORARY TABLE。在异常路径也清理，保留最初的异常及驱动原因。采集连接退出时关闭。探测失败不发布快照，也不回退为普通字典结果。跨连接或跨批次不共享临时对象。
- 有候选时需要 [CREATE TEMPORARY TABLES 权限](https://dev.mysql.com/doc/refman/8.4/en/create-temporary-table.html)。表空间、分区或引擎限制可能阻止创建副本。压缩表见[专门流程](#compressed-probe)。正常每批增加 5 次查询，包括创建、两次 SHOW INDEX、一次 ALTER 和清理。没有候选的表不增加查询。探测不会增加运行期的连接数。

<a id="compressed-probe"></a>

### 压缩表的会话级重试

对应 [S317 至 S321](RFC.md#probe-privileges)。ImplicitIndexDetector 只在首次 CREATE TEMPORARY TABLE ... LIKE 收到 MySQL 3500 时进入以下分支。沿用 LIKE 保留索引来源，不能根据 SHOW CREATE 重写一份显式键定义。无需新开关、额外连接或持久化格式。

```mermaid
flowchart TD
    A[创建临时副本] -->|直接成功| B[常规探测]
    A -->|其他错误| X[采集失败]
    A -->|3500| C[读取当前会话 innodb_strict_mode]
    C -->|开启| D[仅当前会话临时关闭]
    C -->|已关闭仍然报错| X
    D -->|设置失败| X
    D -->|成功| E[重试原建表语句一次]
    E -->|成功或失败| F[恢复会话原值]
    F -->|建表及恢复均成功| G[核对清单并用 DYNAMIC 和 KEY_BLOCK_SIZE=0 探测]
    F -->|失败| H[清理已创建的副本并停止]
    B --> I[核对结果并清理]
    G --> I
```

- MySQL 的[临时表压缩规则](https://dev.mysql.com/doc/refman/8.4/en/innodb-compression-usage.html)允许非严格模式创建非压缩副本，但副本仍可能保留原表选项。恢复严格模式后在同一条探测 ALTER 中清除压缩选项，避免再次触发 3500。正常成功的路径不读取或修改会话变量。
- 只有当前连接确实需要关闭严格模式时才涉及[受限会话变量权限](https://dev.mysql.com/doc/refman/8.4/en/system-variable-privileges.html)。每批独立处理，成功的重试批共 9 条 SQL。禁止修改 GLOBAL、修改源表或将关闭严格模式的范围扩展到其他探测。
- 关闭成功后在 finally 中恢复。外层按建表成功标记执行 DROP TEMPORARY TABLE，覆盖已建表但恢复失败的情况。重建失败优先于恢复失败，恢复失败优先于清理失败。沿用采集器的异常传播、关闭连接和原子发布规则。

<a id="index-lifecycle"></a>

### 索引来源的演进和刷新

对应 [S322 至 S329](RFC.md#index-lifecycle)。

1. IndexResolver 绑定原索引时按原名查找 RENAME INDEX 或 RENAME KEY 操作。命中即清除该键的隐式标记，包括同名和仅改变大小写的重命名。先完成所有原键绑定，再处理新增键与覆盖淘汰。列重命名、表重命名和可见性变化不清除该标记。SQLite 沿用原来的 implicitIndexes，即使名称和列都没变也要保存新的来源。
2. Bootstrap 在 syncSchema 采集窗口验证通过后、调用 CheckpointStore 前检查来源。旧快照任一表有已确认的隐式键且本次关闭探测时，复用 `Index::isImplicitCandidate()` 的候选规则检查整个新库，发现一个候选即拒绝。两次扫描可分别提前结束。禁止按名称、结构相等或摘要继承来源。已开启探测但探测失败的路径仍由采集器终止。首次建点与 reset 不调用该检查。
3. 采集和消费可由调用方分别创建实例，权限见[账号矩阵](RFC.md#probe-privileges)。RESUME 先加载并验证原断点，检查源及打开复制流时不选择业务库。没有断点就停止，重连亦不重新采集。每个候选源均需具备对应复制权限。管理操作由调用方使用采集账号执行，组件不保存凭证、不管理第二套连接。

```mermaid
flowchart TD
    A[syncSchema 读取原断点并完成采集校验] --> B{本次已开启探测}
    B -->|是| P[原子替换结构并保留位点及待决 XA]
    B -->|否| C{旧快照有已知隐式键}
    C -->|否| P
    C -->|是| D{新快照任一表仍有候选}
    D -->|否| P
    D -->|是| E[拒绝刷新并保留原断点]
```

<a id="key-parts"></a>

## SQL 定位、索引成员与快照会话

对应 [S330 至 S342](RFC.md#key-parts)。

1. **定位表达式**　TablePlan 按既有顺序选择完整定位键。SqlBuilder 单独生成每列的等值条件，ValueEncoder 继续按 before 和 after 的原始掩码编码参数。SET 最多 53 个成员时最大掩码为 2⁵³−1，保留列侧直接比较。54 至 64 个成员在等式两侧显式转换为 UNSIGNED，避免隐式比较发生舍入或漏匹配。列侧 CAST 可能增加扫描成本。不能用 LIMIT 或附加一次不精确比较来补救。64 成员 SET 以及 BIT、BIGINT 以字符串绑定的无符号大数先显式转为 DECIMAL(20,0)，再转 UNSIGNED，防止预处理在转换前按有符号范围截断。ENUM 与其他整数保持原规则。
2. **结构语义**　IndexPart 将普通列名或函数占位、前缀长度和方向放在一起。列绑定按成员删除或改名。DDL 读取 DESC，字典按 STATISTICS.COLLATION 的 D 还原方向。Index 判定两种不同的条件。支持外键只检查 BTREE 的前 N 个完整升序列。隐式候选则要求整个非唯一 BTREE 都是完整升序列。SQL 唯一定位不排除降序。探测前后用 SHOW INDEX 的 Collation 校验方向。ForeignKeyDefinition 保留约束名、可选索引名和级联信息，仅在缺少覆盖键时按约束名、索引名、自动派生的顺序建键。
3. **采集会话**　专用会话原有 SET 语句追加 `/*!80030 , SESSION show_gipk_in_create_table_and_information_schema = ON */`。在读取字典和 SHOW CREATE 前，主连接与每个并行采集连接都执行同一条语句。旧版本由 MySQL 忽略版本注释。无需探测变量或修改全局配置，普通恢复不查询当前字典。

```mermaid
flowchart TD
    A[DDL 索引声明] --> B[IndexPart 有序成员]
    C[字典和快照解码] --> B
    B --> D[Index]
    F[ForeignKeyDefinition] --> G[IndexResolver]
    G --> H{已有索引覆盖外键前缀}
    D --> H
    H -->|否| I[按命名优先级建立隐式键]
    H -->|是| J[复用已有索引]
    D --> K[探测与刷新共享候选判断]
    D --> L[TablePlan 选择 SQL 定位键]
```

快照仍以 columns、稀疏 prefixes 和稀疏 descending 保存有序成员，后两者以从零开始的成员序号为键。默认升序省略。SQLite 断点 v10 和 XA v6 共用 SnapshotCodec，拒绝方向未知的旧格式。CheckpointStore 继续负责原子提交。是否分离位点存取、延迟初始化 SchemaDecoder，留待轻量级查询和规模验证时评估。
