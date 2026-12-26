# MySQL CDC 设计说明

**开发草案**　对外行为与验收条件以 [RFC](RFC.md) 为准。本文说明哪一层作决定，状态存在何处，故障后如何重建。实测数据见[当前基线](RFC.md#baseline)和[历史验证](docs/verification-history.md)。

| 阅读路径 | 设计入口 |
|---|---|
| 从应用到存储 | [总览](#overview) · [模块职责](#modules) · [状态归属](#refactoring) · [启动](#startup) |
| 从物理事件到事务 | [复制流](#protocol) · [结构和映射](#schema) · [组装和 XA](#transaction-status) · [交付和确认](#delivery) |
| 恢复或改变起点 | [SQLite](#storage) · [跳转](#phase3) · [主备切换](#failover) · [异常与重连](#reconnect) |
| 使用与扩展 | [缓存](#buffers) · [SQL](#sql-design) · [运行指标](#runtime-design) · [部署边界](#extension) |

> **断点格式 v12，待决 XA 载荷 v7。** 按[历史结构与主键契约](RFC.md#schema-contract)保存有序列和真实主键。开发阶段不迁移旧格式。[链式注册回调](RFC.md#subscription-callbacks)、单源续读和按 GTID 集合换源的边界不变。

<a id="overview"></a>

## 1. 从复制流到业务回调

一次订阅对应一个数据库、一个本地 SQLite 文件和一条活跃复制流。[主备切换](#failover)说明如何用同一份订阅状态依次连接可信的复制节点。目标是在停机期间发生多次改表、日志轮转或 XA 分支交错时，仍按每笔事务发生时的字段含义交付数据。

**恢复的基本要求**是从上一次本地提交继续时，能解释下一条日志，也能完成所有已经读过但尚未结束的 XA 分支。为此，位点、可选的 GTID 集合、有序表结构和待决 XA 必须一起恢复。

调用契约见 [RFC 支持范围](RFC.md#scope)。调用方负责配置类型和备用地址结构，组件负责协议范围和订阅互斥。组件不推测调用意图，不为错误顺序补做操作，也不为内部类的任意组合维护兼容行为。数据完整性检查覆盖实际的源端事件和本地恢复状态。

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
    E -->|rows| X["展开载荷，按完整流校验事务边界"]
    L --> X
    X --> G["SchemaDecoder 应用 DDL 并映射行"]
    G -->|rows| H["逐行返回 NamedRow"]
    G -->|subscribe| I["TransactionAssembler 按事务边界组装"]
    I --> J["SubscriptionSession 串行交付"]
    J --> T["CheckpointTracker 按策略合并完整边界"]
    T --> K["CheckpointStore 原子保存恢复状态"]
```

[协议适配层](src/Protocol/ReplicationConnection.php) 复用 mysqli 的连接、认证、TLS、网络压缩和报文读取。CDC 自己负责复制命令、校验码、事件解析、事务和恢复。采集连接只在启动阶段使用，日常应用 DDL 无需额外的 MySQL 连接。

四个启动入口共享 AUTO 和 RESUME。重置只通过独立的管理方法执行。`stop()` 仅向当前 `subscribe()` 会话发出停止请求。原始事件和具名行由调用方结束迭代并释放生成器。各入口的起点和副作用见 [RFC 启动与清空](RFC.md#startup)。

入口的锁、返回值和副作用见 [RFC 公共 API](RFC.md#api)。

<a id="modules"></a>

## 2. 模块职责与依赖方向

入口按调用目的装配运行对象。下表给出主要写入者，[状态归属](#refactoring)列出各对象的生存期和重建时机。

| 模块 | 职责和状态 |
|---|---|
| MysqlCdc | 管理锁、会话和公开入口，保存实例的回调注册并在订阅开始时固定本次回调 |
| Bootstrap、[SourceInspector](src/Runtime/SourceInspector.php) | 前者选择采集或恢复，后者检查源端身份、日志和候选资格 |
| SnapshotBuilder、SchemaSnapshotReader、SchemaVerifier | 按顺序固定采集窗口、读取字段及主键、验证结构适用范围和窗口内事件 |
| [SubscriptionRunner](src/Runtime/SubscriptionRunner.php) | 管理一次订阅内各轮尝试的启动模式、候选选择、停止和重连 |
| ReplicationConnection、EventDecoder | 前者管理复制报文，后者按文件校验并解码物理事件 |
| BinlogHistory | 维护文件、已读位置、轮转证据，向三个入口提供连续事件 |
| QueryClassifier、DdlParser | 分类器识别控制、XA、运维和对象类别。解析器只处理结构语法 |
| DdlScope、SubscriptionSchema、SchemaRepository | 依次负责范围裁剪、原语句归属与订阅检查、结构演进与有序变化 |
| SchemaDecoder | 按源版本应用 DDL，委托 StatementContext 管理表映射并解码具名行 |
| TransactionBoundary、TransactionAssembler | 前者校验组与事务阶段，后者按序收集事件和 DDL 引用，完整行流可单独复用前者 |
| SubscriptionSession | 驱动本轮消费循环，响应停止请求，处理缺失 XA、交付和进度登记 |
| TransportFailure、SubscriptionRetry | 前者识别传输错误和操作阶段，后者登记异常、维护连续失败次数并解释断线决策 |
| SubscriptionMonitor | 记录阶段、活动时间、累计工作量和实际重连总数，读取跟踪器的进度 |
| CheckpointTracker | 管理处理进度、已落盘位置、确认批次与刷新时机 |
| CheckpointStore | 统一提交本地事务。SchemaStore、XaStore 和 SeekWorkspace 使用同一连接处理结构、待决分支和跳转 |

Schema 不依赖复制连接、SQLite 或业务回调。存储层消费结构变更结果，不重新解析 SQL。同一份状态由一个模块维护，读取位置由历史跟踪持有，处理完成和已落盘的位置由断点跟踪器持有。

<a id="access-design"></a>

### 目录与装配

- 组件接口和抽象类统一放在 [AbstractInterface](src/AbstractInterface)，接口采用 XxxInterface，抽象类采用 AbstractXxx。事件体实现 [EventDataInterface](src/AbstractInterface/EventDataInterface.php)，解析后的 DDL 实现 [DdlStatementInterface](src/AbstractInterface/DdlStatementInterface.php)。具体实现随所属模块存放。PHPUnit 基类沿用测试目录和命名。
- Runtime 组织启动、消费、跟踪、重试、有限扫描和 GTID 定位。BinlogScanner 与 GtidLocator 同属运行层，Protocol 可使用 Binlog 解码，Binlog 不依赖 Protocol、Runtime 和 Storage。
- Buffer 管理事件估算、编解码、内存与文件。Storage 管理 SQLite、订阅锁及工作库。两者共用事件块格式。跨层共享的 StartupSnapshot、CheckpointProgress、TransactionLimits 和 ServerVersion 保留在根目录。
- 查询连接在 finally 关闭。ReplicationConnection 独立控制复制会话，继续复用 TransportFailure。

[SubscriptionSession::fromConfig](src/Runtime/SubscriptionSession.php) 使用具名参数装配已有值对象。[BufferOptions](src/Buffer/BufferOptions.php) 统一读取缓存阈值和目录，CheckpointTracker 独占批次计数和刷新期限。重连复用订阅配置并重新建立会话。消费循环通过事件和源端心跳检查时间，不在业务回调执行中刷新当前事务。

消费目的决定组装和存储动作，详见[两个消费入口](#consumer-modes)、[工作库](#seek-cost)和 [S219 至 S226](RFC.md#access-cases)。

<a id="refactoring"></a>

## 3. 状态归属与一致性

[恢复状态](RFC.md#state-model)统一使用 R、P、C 和 D、S、X。同源同历史内 `C ≤ P ≤ R`，按源端文件次序和文件内偏移比较。P、C 只能停在完整组或验证通过的文件边界。切换源时先按 UUID 区分两边的位置。对外规则见[确认契约](RFC.md#checkpoint-policy)、[退出矩阵](RFC.md#exit-matrix)和[验收场景](RFC.md#checkpoint-cases)。

文件模式的恢复状态由下一读取位置、该位置的结构、终态尚未确认的 XA 三部分组成。`Checkpoint` 对象描述前两部分，待决记录由同一个 SQLite 文件保存。仅复制 `Checkpoint` 对象无法恢复跨起点的准备段。所有阶段沿用现有订阅锁及 SQLite 事务，不引入常驻辅助连接。完整的操作矩阵见 [RFC 管理操作的结果](RFC.md#roadmap)。

| 状态 | 谁维护 | 有效期与重建方式 |
|---|---|---|
| 配置、回调、停止请求和锁 | MysqlCdc 固定本次参数，SubscriptionRunner 持有停止状态并调度各次尝试 | 一次显式订阅。重连不释放锁、不重取注册 |
| 物理边界 R、文件头与轮转证据 | BinlogHistory | 一条复制流。重开流时从断点和源文件清单重建 |
| 语句表映射、结构与事务阶段 | StatementContext、SchemaRepository、TransactionBoundary | 映射限本语句。结构从 S 顺序演进，未完成组随尝试丢弃 |
| 事务事件与准备段 | TransactionAssembler、EventBuffer，落盘后由 XaStore 保存 X | 普通事务只为本次处理缓存。准备段必须跨重启，按 XID 恢复 |
| P、C 的内存视图及尚未提交的 GTID | CheckpointTracker、GtidProgress | 本次尝试。故障不把 P 写回，重连从已提交状态重建 |
| C、D、S、X 的正式值 | CheckpointStore | 同一 SQLite 事务发布。跳转工作库和匿名缓存文件均不能独立续读 |
| 运行指标和连续失败次数 | SubscriptionMonitor、SubscriptionRetry | 一次显式订阅，按各自时点更新。不能用于推断恢复位置 |

<a id="session-boundaries"></a>

### 订阅的停止与交付边界

[验收 S396 至 S404](RFC.md#session-cases)。`MysqlCdc` 在通过实例互斥检查后同步登记 Runner，再解析 SQLite 路径并打开文件锁。占用失败不能释放别人的登记。退出时即使尚未拿到文件锁也须解除本次登记。Runner 统一持有停止标记，每次尝试创建独立 Session，通过同一个停止判定处理拉流、重试和事务交付。seek 只使用本次传入的缺失决策。

`SubscriptionSession` 以布尔值区分完整处理和交付前取消，异常仍直接向上传播。普通事件与压缩内部事件在刷新后立即观察停止状态，避免生成器在检查前先执行下一步。缺失决策已经返回 true 时按授权跳过，不得将其当作恢复期间取消。

```mermaid
flowchart TD
    A[组装完成] --> B[按需恢复 XA 并校验]
    B --> C{已请求停止且尚未开始交付或决策}
    C -->|是| D[仅尾刷此前完整组]
    C -->|否| E[交付或完成缺失决策]
    E -->|异常或未授权| F[传播错误且不补写]
    E -->|正常返回或无需交付| G[登记进度并按策略提交]
    G -->|写入失败| F
    G -->|成功或等待批量| H[完成组统计和首组进展]
    H --> I[若首次提交则更新确认源并按需通知]
    I --> J{是否停止}
    J -->|是| D
    J -->|否| K[读取下一事件]
```

停止不打断已进入的业务回调。轮转、到期和正常尾刷在写入成功后使用相同的确认通知出口，无需虚构处理组。TLS 握手的网络重置由 TransportFailure 限定在驱动的 CONNECT 阶段和明确网络错误码，证书失败及未识别错误不进入决策。

### 状态跨层传递

1. **进度和快照。** BinlogPosition 描述物理边界。[CheckpointProgress](src/CheckpointProgress.php) 在确认时冻结新位置、结束时间、最近 GTID、集合文本及地址。SQLite 始终用旧 UUID、文件和位置作更新条件。[StartupSnapshot](src/StartupSnapshot.php) 保存已验证的库表映射和已解析集合。切换起始坐标复用两者，结构演进及 GTID 增量各自使用写时复制的工作对象。GtidProgress 在回调前核对当前组标识，在交付成功、无需交付或明确授权跳过后才将该组计入工作集合。任何未确认状态都不回写启动快照。
2. **启动。** SourceInspector 负责元数据查询和准入，SchemaVerifier 只验证事件和范围。SnapshotBuilder 复用 SchemaSnapshotReader，先验证窗口，再建立起始集合。[Bootstrap](src/Runtime/Bootstrap.php) 分开处理已有断点、建点、重置与同步结构。拉流入口用 [StreamStart](src/Runtime/StreamStart.php) 区分断点来源和当前节点。管理操作和只读流不选择候选。
3. **订阅。** 一次 subscribe 固定配置和注册，SubscriptionRunner 在各次尝试之间保留监控、选源和重试状态。收到停止请求后不再开始下一轮。协议适配层识别传输故障，SubscriptionRetry 取得重连决策。SubscriptionSources 只维护地址顺序。候选检查结束、连接下一节点及正式拉流前都观察停止状态。每次尝试有独立的历史和组装状态。GtidHandoff 只需日志历史和停止判定，与常规恢复共用轮转和文件相邻关系判断。只有自动定位的已覆盖前段允许跳跃。
4. **存储。** CheckpointStore 独占正式 SQLite 事务。[SchemaStore](src/Storage/SchemaStore.php) 管理表定义、库元数据及增量变化。[SeekWorkspace](src/Storage/SeekWorkspace.php) 管理 ATTACH、继承和合并，正式库在一次事务中核对旧位置并发布。XaStore 在解码块时记录首个不完整镜像，先完成整段校验再报告镜像错误。超过缓存阈值时，先写出此前留在内存的事件，再直接复制触发溢出的块和后续已校验块。回调开始时不持有 SQLite 写事务，事件集合脱离数据库仍能正反向遍历。

正式进度由 CheckpointTracker 冻结，或由已验证的 Checkpoint 提取。仅从 Transaction 构造文件模式进度的辅助逻辑放在测试目录。

验收见 [S198 至 S209](RFC.md#refactor-cases) 和[交付阶段](RFC.md#delivery-stages)。

<a id="startup"></a>

## 4. 启动、采集与同源恢复

下图说明默认文件模式的首次建点和同源恢复。`reset` 指无参重置。GTID 模式在初始快照发布前还需[重建起始集合](#gtid-baseline)。指定 GTID 的重置见[指定组后重建](#reset-after)。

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
    D -->|一致| I["复用本次读取的 C 和结构，XA 按需读取"]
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

[SnapshotBuilder](src/Runtime/SnapshotBuilder.php) 在读表结构前后各采样一次。采集连接克隆调用方配置，固定使用 utf8mb4，并固定会话转义规则。由 [SchemaSnapshotReader](src/Runtime/SchemaSnapshotReader.php) 在主连接读取字典，按物理列序采集类型、字符集、生成列、引擎与库表排序规则，另按键内顺序采集真实主键。

若 P0 至 P1 只有可识别的普通 ROW 事务，窗口内表结构未改变。保存 P0 可以交付采集期间的写入。保存 P1 会漏掉这些写入。SchemaVerifier 使用 [BinlogHistory](src/Binlog/BinlogHistory.php) 检查物理连续性，对整个实例的窗口做保守判断，遇到 DDL、XA、未知事件、跨文件或回退就停止此次采集。失败后需重新尝试。

首次采集、`reset()` 和 `syncSchema()` 按 `setCheckCascadingForeignKeys(true)` 检查目标库已有的 CASCADE、SET NULL 外键。该开关默认关闭，开启后也检查运行中新增的约束。组件不合成源端没有记录的级联行。启动时不查询实例的待决 XA，独立结束段按[缺失决策](#phase1)处理。

<a id="index-probe"></a>
<a id="compressed-probe"></a>

### 一次采集中的字典读取

[SchemaSnapshotReader](src/Runtime/SchemaSnapshotReader.php) 在同一查询会话读取 COLUMNS 与 TABLES 的连接结果、库默认排序规则、STATISTICS 中 INDEX_NAME 为 PRIMARY 的有序成员。保留 SEQ_IN_INDEX 的顺序、SUB_PART 和 COLLATION 的降序标志。不能从 COLUMN_KEY 推断主键。8.0.30 起在该会话显示 GIPK，避免漏掉首列。按表和列校验归属，无法绑定的主键使采集失败。可选级联检查另查 REFERENTIAL_CONSTRAINTS。

不逐表读取 SHOW CREATE，不创建临时副本或并行查询连接。压缩表和其他表遵循同一路径，不修改严格模式，不要求 CREATE TEMPORARY TABLES 或 SESSION_VARIABLES_ADMIN。[采集与消费账号](RFC.md#probe-privileges)可以各自运行，RESUME 仅使用已确认的历史结构，重连不重新采集。

P0、字典查询和 P1 共用同一查询连接。窗口内出现影响结构一致性的事件或轮转时，按原规则拒绝采集。核验日志仍使用独立的有限复制流。

<a id="special-events"></a>

### 特殊 Binlog 事件的结构检查

组复制兼容性按事件验证。CDC 只使用当前节点的复制流，不增加集群配置、成员查询或额外权限。组复制的 VIEW_CHANGE 描述成员关系，不能据此推断复制连接已经换源。每条采集连接和扫描连接仍须核对实际源 UUID。换源沿用[主备切换](#failover)的独立准入流程。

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

1. **读取本地状态**　CheckpointStore 检查版本和结构，从同一已提交状态取得 C 及其历史结构，待决 XA 在遇到终态时按需读取。`getCheckpoint()` 只读本地。重连时丢弃未确认的内存进度。
2. **检查源端**　SourceInspector 核对源 UUID、订阅库和大小写模式。检查清单中包含该文件，且 `4 ≤ C.position ≤ 文件大小`。缺文件报 `BINLOG_PURGED`，越界报 `INVALID_POSITION`。允许目标库已删除，由后续日志还原 DROP 和重建顺序。独立 `initialize(RESUME)` 到此返回，范围检查无法证明事件边界。
3. **打开复制流**　ReplicationConnection 以 `COM_BINLOG_DUMP(C.file, C.position)` 请求数据。比如 C 为 `binlog.000123:943718400`，请求位置就是 `943718400`。位于文件末尾时允许等待新事件或轮转。即使已经读过 900 MiB，也不为恢复下载这段历史。
4. **验证后交付**　BinlogHistory 以 C 为初始物理边界。处理起始控制包后，从第一条物理事件开始检查长度、位置、适用的 CRC32 及轮转依据。源端拒绝请求或检测失败时保留最后确认状态，禁止自动改用最新位置。仅可重试的传输错误进入[重连决策](#reconnect)。

**状态与成本**　断点不保存历史摘要，消费过程不计算逐事件的历史摘要。普通恢复不扫描 `[4, C.position)`，不提供完整摘要开关或头尾抽样。读取本地结构和源端清单仍有成本。事件 CRC32、临时文件块、XA 块和分支的完整性校验各自保留。`HISTORY_MISMATCH` 仍用于实际读到的断档、重叠、回退、无依据轮转或有限区间提前结束。

**维护边界**　SQLite 只维护当前断点及其恢复所需的表结构、待决 XA 等状态。确认新进度时原子更新这些状态，不另存历次断点。SQLite 文件的备份、迁移和归档由调用方负责。

停机期间正常写入 binlog 的人工 DDL 与业务 DDL 同样按序演进。若运维恢复备份、重置或替换日志、绕过 binlog 改表，旧 UUID、同名文件和合法偏移可能全部复用。组件无法据此认定两段历史一致，也无法判断下游已补到哪里。维护方须在恢复前对齐源端、下游、起点结构与待决 XA，按 [RFC 的维护约定](RFC.md#direct-resume) 选择操作。

<a id="phase1"></a>

### 起点前的 XA 和人工刷新

初始化和重置不读取 `XA RECOVER`。源端未决列表不包含准备时的行和结构，无法据此重建 X。采集窗口内仍检查 XA、DDL 和轮转。订阅和跳转遇到没有本地准备记录的独立终态，按[缺失 XA 决策](#missing-xa)处理。`events()` 和 `rows()` 不执行这项决策。

**只刷新结构。** `syncSchema(): Checkpoint`，与 `reset()` 共用管理入口、采集连接和 `SchemaSnapshotReader`，分别处理发布。

1. 独占订阅锁，按 RESUME 要求读取并验证原断点 C、源身份、订阅库、大小写模式及 C 的文件和位置范围。没有 C 则报 `NOT_FOUND`。
2. 按 P0、结构、P1 的原采集顺序读取，沿用窗口校验、字符集及可选外键检查。源端读取期间不占用本地写事务。P0、P1 仅用于采集验证，均不替代 C。
3. 采集窗口通过后用一个 SQLite 事务核对 C，替换完整表清单、列、主键及库级结构元数据，包括移除新快照中已不存在的表。保留原文件、位置、事件时间和全部待决载荷。准备段内部的历史表定义不随刷新改变。提交成功后返回新快照，失败则回滚。

调用者负责确认 C 之后第一条待解码的行已适用本次采集的结构，并且积压期间无尚需从旧结构演进的变更。采集窗口只能说明 P0 到 P1 之间的稳定性。该入口不遍历积压、不补发 DDL、不修复无法通过校验的断点。若消费停在无法解析的 DDL，刷新不会越过它。例如旧分支准备时使用 `price`，刷新后列名变为 `amount`。旧事件的 `toSql()` 仍写 `price`，需要应用核对目标表或映射列名。参见 [S64、S65](RFC.md#phase1-cases) 和 [S83](RFC.md#review-xa)。

**重置与清空。** `reset()` 跳过旧快照解码，先在源端采集并验证新起点。随后在一个 SQLite 事务内移除四张 CDC 表、按当前格式建表并写入新快照。任何一步失败都保留原状态。`clear()` 只执行本地移除，保留数据库文件和锁文件。两者均不检查本地待决数。详见 [RFC 管理操作](RFC.md#startup)。

<a id="protocol"></a>

## 5. 复制协议与物理连续性

### 实时连续性

[BinlogHistory](src/Binlog/BinlogHistory.php) 在返回原始事件或送入结构解码前验证实时事件。历史扫描和实时读取共用物理边界检查，普通事件的结束位置应等于已读位置加原始事件长度。实际 ROTATE 和 STOP 也需要验证。断档、重叠或回退时先报 `HISTORY_MISMATCH`，不能把错误事件交给字段映射、事务组装或确认逻辑。详见 [S40、S41](RFC.md#continuity)。

起始模拟轮转用于核对请求的文件和位置。起始格式描述供解码器设置版本和校验方式。请求位置大于 4 时，补发的格式描述不能改变 C。请求位置为 4 时，实际文件的格式描述按物理事件计入一次。模拟轮转和心跳不推进物理边界。格式描述的文件使用标志沿用 CRC 的规范化规则。

### 文件轮转

轮转必须处在事务边界。真实 ROTATE 声明目标文件。源端正常重启可能只留下 STOP，再由复制连接发出模拟轮转。缺少 STOP 时，仅当启动时的日志清单证明旧文件大小等于已读位置且目标是紧邻后继，才接受该模拟跳转。

目标必须从位置 4 开始。等待格式描述及紧随其后的 PREVIOUS_GTIDS，按下图的轮转规则一次提交新文件及文件头结束位置。保留最近确认的事务时间、表结构和待决 XA。若此前失败，仍需源端保留旧断点文件。参见 [S02、S07、S12](RFC.md#scenarios)。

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

文件头尚未确认时，CheckpointTracker 仍在旧文件上。心跳检查冻结的旧边界是否到期，不借用新文件名或位置。有限扫描在预期位置之前遇到 EOF 时报告目标和实际位置，不把无法确认的历史自动归为可重试故障。连接阶段由实际 connect 调用标记。服务端连接数耗尽只在建连时重试，查询中断只在常驻续读时重试，明确的会话终止按实际阶段重试。

### 有限扫描与复制心跳

[ReplicationConnection](src/Protocol/ReplicationConnection.php) 使用复制心跳。请求间隔为 `min(timeout / 2, 上限)` 秒，`subscribe()` 逐笔确认时上限 1 秒，业务合并时取刷新间隔并限制在 0.1 到 1 秒之间，`events()` 和 `rows()` 上限 30 秒。以默认 15 秒读超时为例，分别请求 1 秒和 7.5 秒。调度和网络延迟会影响实际到达时间。订阅的网络读取超时可交给[重连决策](#reconnect)，默认仍向上传播。

- 追平日志后，心跳可唤醒停止检查和已处理事务的到期刷新。没有待刷新的事务时不写 SQLite。心跳自身不触发业务回调，也不能结束事务。
- 历史扫描与实时跟踪统一排除 `HEARTBEAT`、`HEARTBEAT_V2`。在检查物理事件位置之前识别心跳，同步排除在复制层的扫描进度计算之外。不能把心跳报告的位置当作已验证字节，也不能让心跳掩盖真实事件断档。
- 只在有固定终点的扫描中记录最后一次物理进展时间。连续收到心跳却没有读到目标位置时，在心跳到达时检查距上一次物理进展的时间。达到配置的读取超时后抛出 `RuntimeException`，报告目标位置和最后的物理位置，保留断点。总扫描耗时可以超过一次读取超时。追平后的正常空闲订阅不适用此上限。

心跳到达时才检查无进展时长。若心跳间隔稳定为 H，检测通常发生在 `timeout` 到 `timeout + H` 之间，网络延迟和协程调度可能继续推迟检测。无报文到达时走单次读取超时。两种超时均不推进断点，具体时序见 [S30](RFC.md#heartbeat-cases)。

默认文件模式首次采集若 P0 = P1，直接保存快照。若 P0 < P1，临时连接从 P0 检查 `[P0, P1)`，不缓存其中的事务。GTID 模式在窗口验证通过后再重建 D0。两种模式都先原子保存 P0，流式入口随后从 P0 打开正式流，交付窗口内写入及后续事务。初始写入失败时不启动交付。独立初始化和重置不保留连接。见 [V01](RFC.md#capacity) 和 [V10](RFC.md#failover-workload)。

按库批量读取字段、默认排序规则和主键。字典查询次数与表数无关，按[批量采集](#index-probe)及 [V05](RFC.md#capacity) 验证。

<a id="finite-scan"></a>

### 有限范围扫描与发布边界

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
    D --> H["BinlogHistory 核对位置和轮转"]
    H --> P["SchemaVerifier 判断结构适用性和采集窗口"]
    H --> B["SeekTarget 截取 B 之前的前缀并复核目标至 E"]
    B --> T["SubscriptionSession 演进 C 至 B"]
    T --> W["CheckpointStore 工作库增量与原子发布"]
    P --> Q["交回采集入口，按初始化、重置或刷新规则发布"]
```

四种模式共享事件头、CRC 和物理位置校验。模式不改变原始字节，不向用户暴露配置。字段解码仍由 SchemaDecoder 及 RowDecoder 按实际需要执行。管理入口将单个 GTID 解析为 [GtidIdentifier](src/Binlog/Gtid/GtidIdentifier.php)，精确比较 UUID、可选标签及序号。普通订阅无需为每笔事务构造定位对象。[GtidBoundary](src/Binlog/Gtid/GtidBoundary.php) 保存 B 和 E。前移演进流到 B 时切换到 GTID 模式，只复核目标组，不把 E 写成跳转后的断点。

### 校验分层（S278、S279）

EventDecoder 在模式分流前校验 XID 固定长度，扣除实际校验尾。未展开的载荷保持物理扫描。HEADER、GTID 不解析 QUERY 文本，GtidBoundary 保留物理边界职责。SCHEMA 与 FULL 共用 [TransactionBoundary](src/Binlog/Transaction/TransactionBoundary.php) 核对普通事务、XA 分支和独立视图变更组。结构扫描额外检查采集窗口，订阅及跳转由 TransactionAssembler 组装业务事务。

<a id="extended-design"></a>

### 压缩载荷与扩展事件

[公开契约](RFC.md#extended) · [验收 S236 至 S247](RFC.md#extended-cases)

原始读取与指标保留外层事件。历史连续性检查之后才展开载荷。依据 [MySQL 载荷头](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/codecs/binary.cpp) 读取长度编码字段。扩展只返回解压数据，按 [RFC 8878](https://datatracker.ietf.org/doc/html/rfc8878) 逐块输入 ZSTD 帧，检查最后一块、校验尾、帧长及可选的展开总量。按内部事件长度切包，内部不重复扣除 CRC。只有终态可结束载荷，校验通过才向组装器提交末事件。定位和集合扫描按外层长度认定组尾，采集窗口检查内部 QUERY。协议解压与匿名事件缓存各自独立。

**载荷校验。** SCHEMA 和 FULL 共用组头解码及 TransactionPayload。组头有 transactionLength 时核对组头到外层载荷末尾的物理跨度。载荷字段 1 对应载荷体字节数，字段 3 是[可选的展开长度](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/codecs/binary.cpp#L66-L75)。存在时逐块扣减并在结尾核对，缺失时仍按实际流结束判断最后一个事件。前瞻一个非空块，跳过空输出并等帧尾检查通过。共用内部事件类型、QUERY 控制语句和组尾检查。完整事务组装仍负责 XA 分支匹配、DDL 和行语义，采集扫描无需构造业务事务。见 [S263 至 S265](RFC.md#handoff-payload)。

**资源与兼容性。** 读齐内部事件头的 19 字节即检查单事件长度，在继续拼接和解码前执行 maxInnerEventBytes。保留原有物理限额、文件阈值和业务事件数口径。按连接自身 VERSION() 在 8.0.26 切换复制变量名称。复制会话在同一次查询中核对 UUID、版本及全局校验算法，再设置对应的校验算法和心跳周期，无额外查询。见 [S266 至 S269](RFC.md#handoff-payload)。

<a id="lifecycle"></a>

### 消费顺序与资源生命周期

[验收 S248 至 S259](RFC.md#lifecycle-cases)。每个订阅独占回调、锁和监控。每次连接独立创建历史校验、解码、事务组装和进度状态，重连从已持久化快照重新建立。

#### 单个物理事件驱动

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

<a id="schema"></a>

## 6. 历史结构与字段映射

**解析边界。** CDC 消费 MySQL binlog 中的 QUERY 事件。源端负责 SQL 合法性检查，解析器负责提取会影响订阅的对象、列序、类型、主键和事务语义。手工拼接的 `RENAME TO …, EXCHANGE PARTITION …` 等非法组合不要求专门校验。独立调用 `SchemaRepository` 时，解析成功也不能证明 SQL 可在某个 MySQL 版本执行。见 [RFC 输入边界](RFC.md#ddl-scope)。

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

[QueryClassifier](src/Binlog/QueryClassifier.php) 检查源端错误码并按版本和 SQL_MODE 分类。XA 控制命令携带规范化分支标识，与二进制准备事件共用标识编码。运维类别交给 [SubscriptionSchema](src/Binlog/SubscriptionSchema.php) 按订阅库决定是否忽略。TransactionBoundary 判断事务阶段，TransactionAssembler 收集事件。采集窗口对 QUERY 仅复用普通事务控制的识别。[特殊事件的组边界](#special-events)在结构扫描时单独核对。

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

- **控制语句**由 TransactionBoundary 判断阶段。保存点操作只在活动事务或尚未 END 的 XA 分支中放行，既不结束事务，也不反向修改已读行。XA END 后继续校验分支标识和下一阶段。
- **已识别的 DDL** 由订阅层解析默认库与显式库名，保留对象类型。外库 `CREATE TABLE … SELECT` 的建表和行可以被过滤，其外围事务仍须读到结束。跨订阅边界的交换按下文停止。
- **已知无影响的语句** 按顶层对象识别，包括 ALTER VIEW、存储过程、函数、触发器、事件和空间参考系的定义，以及被源版本条件排除的整条语句。无需执行或解析过程体内的 SQL。独立语句可按空事务确认，普通事务内忽略一条语句不能触发确认。XA 分支中只放行符合当前阶段的 XA 控制和保存点操作。
- **无法确定影响的语句** 在独立 QUERY、普通事务和 XA 中均抛 `BinlogException`。已知但不支持的语句形式 DML 同样停止。错误应包含文件、位置和原因。任何分类都不能绕过当前阶段的限制，例如 XA END 后不得用无关语句替代准备或结束事件。

**运维语句的分类。** 先检查源端错误码，再用与 DDL 相同的词法规则识别顶层语句。业务库允许忽略账号和角色管理、授权与撤权、`SET DEFAULT ROLE`、`ANALYZE TABLE`、`OPTIMIZE TABLE`、`CREATE AGGREGATE FUNCTION` 和 [S35](RFC.md#query-cases) 列出的 FLUSH 子项。`FLUSH TABLE` 和 `FLUSH TABLES` 共用表名列表分支。普通刷新选项单独逐项检查，不能仅凭 SET 或 FLUSH 放行。订阅 `mysql` 系统库时不适用这组规则。`REPAIR TABLE`、临时表、表空间和日志文件组仍停止。忽略的语句沿用空事务和 XA 阶段检查，不直接写断点。

保存点按实际 QUERY 分类。[S38](RFC.md#savepoint-samples) 两版本样本均只保留标准化的 SAVEPOINT，未识别的写法继续停止，避免将局部回滚当作整笔回滚。

| 检查或处理 | `events()` | `rows()` | `subscribe()` |
|---|---|---|---|
| 物理事件连续性 | 是 | 是 | 是 |
| QUERY 分类、XA 命令格式与分支标识 | 否 | 是 | 是 |
| 历史结构演进和具名行 | 否 | 是 | 是 |
| 完整流的事务阶段和 XA END 匹配 | 否 | 是，逐行输出 | 是，按组交付 |
| 恢复待决 XA、调用业务回调与确认进度 | 否 | 否 | 是 |

`rows()` 逐行返回，后续 XA END 不匹配或组尾校验失败会停止，已经返回的行无法撤回。独立 `SchemaDecoder::decode()` 可处理片段，不跨调用维护完整流的事务阶段。压缩载荷自身的边界仍须完整。采集使用[采集窗口](#startup)的规则。见 [S35](RFC.md#query-cases)。

`DdlParser::tryParseTokens()` 统一识别表、索引和库 DDL。非目标对象交回 QueryClassifier 分类。目标 DDL 一旦进入语法解析，失败不能退回忽略分支。ENUM、SET 位字面量按字节对齐后与 HEX 共用成员转换，避免依赖机器整数宽度，见 [S46](RFC.md#bit-members)。

[DdlScope](src/Binlog/DdlScope.php) 只依赖 SchemaContext 和已分类的语句。采集检查与运行时共用默认库、显式库、字符集、跨库及多对象过滤规则。范围检查不需要 Table 或 StartupSnapshot。运行时保留原语句单表属性，再按范围演进，级联外键与 EXCHANGE 对端结构仍在 SubscriptionSchema 检查。

SubscriptionSchema 只向 TableFilter 询问表名选择，行映射沿用当前语句的表 ID 缓存。过滤发生在库范围判断之后、创建 RowDecoder 之前。只读和消费入口从相同配置构建规则。

<a id="view-names"></a>

### 同库视图和基表的名称演进

[契约](RFC.md#view-names) · [验收 S410 至 S416](RFC.md#view-insert-cases)。SchemaSnapshotReader 将库默认排序规则与 `information_schema.TABLES` 中的视图名放在同一条查询里。即使没有视图也能取到排序规则，字典采集仍为三次查询。SchemaRepository 按库保存规范化名称集合，独立解析、订阅和跳转共用同一套按序演进规则。只消费顶层对象前缀、目标名及删除列表，保留原语句，不解析 SELECT。ALTER VIEW 不改变名称。

```mermaid
flowchart TD
    A[按默认库和限定名裁剪范围] --> B[在本条语句的副本中按序演进]
    B -->|来源未知或跨界| C[抛错并保留旧断点]
    B -->|基表变化，含混合改名| D[交付原文和基表操作]
    B -->|仅视图名称变化| E[跳过业务回调]
    B -->|纯视图且名称未变| F[沿用空组策略]
    D -->|正常返回| G[原子提交结构头、受影响基表及位点]
    E --> G
    D -->|异常| C
```

名称集合放在 v12 断点结构头中，空集合可以省略。若提供则必须为数组，成员值严格为 true。PHP 会把数字视图名 0 转成键 0，允许其 JSON 表示 `[true]`。比较集合时忽略键顺序，损坏格式按 INVALID_SCHEMA 停止。旧断点未采集视图，不能推定当时没有视图。表定义和 XA 行块不变，沿用 XA v7。常规 DML 不写名称。纯视图名称变动也构成结构确认边界，存储与业务交付分别判断，不能因为没有行事件而漏掉确认。跳转沿用工作库隔离。重置到历史 GTID 时，名称变动与基表 DDL 一样参与结构适用性检查。无额外常驻连接或定时任务。

<a id="ddl-defaults"></a>

### 逐条构建结构（S270 至 S275）

[对应验收场景 S270 至 S279](RFC.md#ddl-default-cases)

SchemaContext 负责名称和库上下文。Binlog 层解析状态码 18 和 16，分别提供 utf8mb4 默认排序规则和 explicit_defaults_for_timestamp。不能用连接或服务器排序规则代替。只向结构构建传入本条 DdlDefaults，不跨事件缓存。显式 COLLATE、显式字符集对应的默认值、继承父级按此顺序选择。

ColumnDefinition 区分未声明 DEFAULT 与显式常量。关闭显式时间戳规则时，未指定 NULL 的 TIMESTAMP 默认不可空。TableEditor 在确定 FIRST、AFTER 后只检查第一个 TIMESTAMP，即使它不符合自动更新条件也结束查找。新定义的非空、非生成、无显式默认值和自动更新属性的首列才补齐自动初始化与更新，保留精度。旧列沿用快照已确定的属性。SQLite 继续保存解析结果。Event 对外列名列表统一为字符串。

### 数据库默认值

用隔离的 MySQL 8.0、8.4 查询 INFORMATION_SCHEMA.COLLATIONS，按 ID 合并名称并核对冲突。运行时离线映射。QUERY 中的 serverCollation 和 utf8mb4Collation 互相独立。前者仅在实际创建库且未指定字符集或排序规则时使用。后者只参与显式选择 utf8mb4 且无 COLLATE 的定义。独立 DDL 调用用 DdlDefaults 提供名称。快照继续保存确定后的名称，无需恢复会话或读取当前库。

### 统一排序规则名称

Charset 根据显式 COLLATE、字符集和继承关系选出实际使用的值。Collation::name 将选中的数字编号映射为名称，将字符串转小写并把 utf8_ 前缀转换为 utf8mb3_。字符集匹配仍由 Charset 判定。DdlDefaults 保留原始值，未选中的默认值无需查询或校验。结构快照只保存确定后的名称。

ColumnResolver 在新定义及转换旧列时，按最终字符集最大字节宽度计算容量。成功写入日志的超长 VARCHAR 或 VARBINARY 使用对应 TEXT 或 BLOB 容量等级。字典和快照按已确定的类型恢复。SubscriptionSchema 只对实际新增的约束执行级联检查，独立仓库不依赖订阅开关。

**级联外键。** `IndexParser::references()` 保留真正外键约束上的 ON UPDATE 和 ON DELETE 动作，供 CREATE 定义和 ALTER ADD 共用。在 `SubscriptionSchema` 确定子表属于订阅库后、应用整条语句前，按 `setCheckCascadingForeignKeys(true)` 拒绝 CASCADE 或 SET NULL。CREATE TABLE IF NOT EXISTS 在订阅库历史字典中已命中时，只跳过新增约束检查。其余情况一次性检查语句的所有子句。结构仓库不读取订阅配置，独立 DDL 解析仍可表达合法约束。快照侧沿用字典检查。无须构建外键依赖图、查询当前表或合成级联行。

**引擎。** 快照取实际引擎，DDL 优先使用显式 ENGINE，LIKE 继承来源表，普通 ALTER 保留原值。只有无来源且省略 ENGINE 的新表按约定取 InnoDB。该值随历史表结构持久化，用于判断回滚事件的表引擎。无需用采集连接的会话默认值猜测写入连接的历史配置。参见 [S66 至 S68](RFC.md#phase1-cases)。

<a id="index-lifecycle"></a>

### 历史主键的演进和刷新

TableEditor 处理同一 ALTER 的全部子句。PrimaryKeyResolver 只维护 PRIMARY，先区分原键和新增键，最后绑定有序成员。原列删除、改名、同名替换时沿用最终列映射和前缀长度规则。内联定义与表级主键共用同一路径。主键成员强制非空。二级索引不参与主键推导，也不从事件中抹掉其操作对象。无法可靠绑定时停止。外键是否可能级联由原有检查单独判断。

syncSchema 仅在调用方确认结构适用后刷新，仍须验证身份与窗口。替换现有结构时保留位点、集合和待决 XA 的历史定义。索引来源不限制刷新。断点 v12 和 XA v7 共用 SnapshotCodec，元数据中 primaryKey 为有序成员列表，无主键时为空。每项记录列名及可选的前缀长度和降序标志。文件缓存使用同一结构表示。禁止旧格式自动重置，见 [S343 至 S350](RFC.md#schema-contract-cases)。

**外键索引**　[历史实测](docs/verification-history.md#member-results)显示字典可能无法区分显式同名键与引擎自动生成的键。匿名唯一键的实际名称受覆盖淘汰影响。CDC 不模拟二级索引生命周期，保留所有相关 DDL 事件和独立的级联检查。

<a id="evolution"></a>

### 结构演进与订阅边界

验收见 [S359 至 S369](RFC.md#evolution-cases)。保持单库单连接串行消费。每轮 SubscriptionSession 负责按序组装、恢复 XA、交付并登记进度。CheckpointTracker 统一判断刷新时机，CheckpointStore 在同一事务提交位点、必要的结构更新与 XA 变化。

**区分操作与持久化。** 解析结果提供完整操作列表。TokenStream 对正整数按十进制数值判断，允许前导零。TableOptions 只按字符集、排序规则、引擎判断定义影响。AlterTable 在纯二级索引、纯改名及无关选项时复用原表，主键识别与 PrimaryKeyResolver 共用。混合操作保留所有子句。SchemaChange 两端均为空时无表定义可写，有定义的改名即使复用同一对象也须保存。逐条演进并保留多表改名的中间步骤。

SubscriptionSchema 比较应用前后的库状态、视图名集合与内存基表数，只冻结改变的结构头。TransactionAssembler 保留组内最近一次更新，后续仅改列不能覆盖先前的头。CheckpointTracker 根据交付的 DDL、视图名称变化和 XA 决定立即确认。SchemaStore 单独按顺序处理基表变化，表数来自该位点的内存结构。结构头为空仍可写基表，基表未变仍可发布新头。见 [S420 至 S429](RFC.md#schema-deltas)。

```mermaid
flowchart TD
    A["订阅范围内的 DDL"] --> B{"实际新增受限约束且开启检查？"}
    B -->|是| X["停止并保留旧断点"]
    B -->|否| C["按历史结构演进，保留原文与操作"]
    C --> D{"订阅回调成功或跳转前缀处理完成？"}
    D -->|否| X
    D -->|是| E{"基表变化？"}
    E -->|是| F["订阅写受影响表，跳转写增量"]
    E -->|否| G{"结构头变化？"}
    F --> G
    G -->|是| H["写结构头"]
    G -->|否| I["原子确认进度和必要的 XA 状态"]
    H --> I
```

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

`Transaction::$schemaHeader` 只在结构头变化时携带大小写模式、基表数、库默认排序规则及视图名称，删库时保留删除标记。仅改列时仍通过 DDL 事件更新基表定义。该属性仅供内部持久化使用。库级操作仍应交付原始 SQL。CDC 在处理数据库选项时只演进影响后续表定义的默认值，识别 ENCRYPTION 不代表需要保存加密配置。判断省略库名时要结合后续选项语法，保留实际名为 `encryption` 的库。省略库名的日志形式见 [S33](RFC.md#database-options)，两版本的 DEFAULT 写法均保留原文。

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

`getSql()` 提供原文，`getSchemaChanges()` 提供结构变化。[有序 DDL 操作列表](#ddl-operations)在同一次解析中取得。参见 [RFC DDL 示例](RFC.md#ddl-examples)。

[顶层 QUERY 识别](src/Binlog/QueryClassifier.php) 按对象关键字组合判断。`CREATE SPATIAL REFERENCE SYSTEM` 不改变订阅库表，按无相关事件处理。`CREATE SPATIAL INDEX`、`CREATE FULLTEXT INDEX` 和 `CREATE UNIQUE INDEX` 仍进入索引解析。已经识别为相关表结构语句却解析失败时必须停止。

<a id="ddl-operations"></a>

### 从同一次 DDL 解析取得操作列表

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

CHANGE、MODIFY、RENAME COLUMN 分别保留 CHANGE_COLUMN、MODIFY_COLUMN、RENAME_COLUMN。分区与表空间维护补充 S86 的四类动作。操作列表区分 CREATE / ALTER / DROP DATABASE、CREATE / ALTER / DROP / RENAME / TRUNCATE TABLE、ADD / DROP / RENAME COLUMN、DROP / TRUNCATE / EXCHANGE PARTITION。枚举由动作与对象组成，如 `DROP_PARTITION`。多表 DROP 和 RENAME 按订阅范围内的目标逐项展开。多子句 ALTER 按语义子句逐项输出，已识别但暂无专用类型的普通改表子句以 `ALTER_TABLE` 表达，保留原文。不给已有专用操作再套一项 ALTER_TABLE。无法判断的结构语句仍按既有规则停止。

`PartitionParser` 在解析时保留名称、ALL 标志和交换表，两端独立补全默认库。大小写、单表归属和跨库拒绝规则沿用[现有 DDL 设计](#ddl-impact)。同库 EXCHANGE 只有一个操作，可对应两项结构变化。每次重读由同一条日志重新生成，操作列表不写入 `cdc_schema`，不改变 DDL 的确认边界。DML 始终返回空列表，保留现有 XA 行载荷。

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

### 局部 JSON 更新

[PARTIAL_UPDATE_ROWS](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_record.cc) 按 UPDATE 读取两侧列位图。每行后镜像先读选项和按全表 JSON 列排序的差异位图，再读 NULL 位图。保留 JSON 容器类型和标量文本，在历史文档上逐条应用 [Json_diff_vector](https://github.com/mysql/mysql-server/blob/8.4/sql-common/json_diff.cc) 路径操作，禁止经 PHP 浮点转换定点数。普通 JSON 不需要构造可变树。

局部 JSON 的旧镜像先保留指向原始报文的读取游标，读取差异位图后按列选择普通文本解码或构建可修改容器。逐行释放旧树，保留 SQL NULL、JSON null 和定点文本的区别。

数组 INSERT 依 [MySQL 数组路径规则](https://github.com/mysql/mysql-server/blob/8.4/sql-common/json_path.h#L103-L106) 将越界位置落在头部或尾部，替换、删除及路径遍历要求目标存在。

<a id="member-and-layout"></a>

### 字段原值与 SQL 结构复用

对应 [S302 至 S309](RFC.md#member-cases)。

1. **保留原值**　只对实际记录且非 NULL 的 ENUM 和 SET 附带前后序号或无符号位图。行解码按物理序号记录，StatementContext 与展示镜像一起映射列名。getBefore 和 getAfter 仍返回原有标量数组。变更检测同时比较两侧原值。定位取 before，赋值取 after。ENUM 0 无法保证写回，拒绝生成。逆向事件交换两侧，EventCodec 同时估算、编码和恢复，文件与 XA 共用。没有成员列时不构造逐字段对象。
2. **统一判定**　普通字符列和 ENUM、SET 各自按类别计数。复用 Collation 规范化已提供的编号，二进制列使用 binary，冲突在创建 RowDecoder 前拒绝。没有元数据时不查当前库。事务阶段由[完整流边界](#boundary-design)统一判定。
3. **SQL 复用**　WeakMap 按不可变 Table 身份惰性缓存列及主键，不反向持有表或事件。每次只从当前 before 取值。DDL 产生新 Table 后自然隔离。显式传参不会改变下次默认调用。

<a id="transaction-status"></a>

## 7. 事务组装与 XA

`subscribe()` 按 binlog 结束段顺序交付包含订阅库事件的事务。提交和回滚共用一个回调，**不提供回滚过滤开关**。CDC 保留日志中实际出现的行及原顺序，调用方根据事务结果、事件类型和历史表结构决定是否处理。

[TransactionAssembler](src/Binlog/Transaction/TransactionAssembler.php) 保留本段行，结束方式由 [TransactionBoundary](src/Binlog/Transaction/TransactionBoundary.php) 判定。[SubscriptionSession](src/Runtime/SubscriptionSession.php) 和 [CheckpointStore](src/Storage/CheckpointStore.php) 共用 `XaPhase::usesPreparedBranch()`，只对独立的两阶段结束段执行恢复与清理。普通组内已产生订阅 DDL 事件时，随后的普通回滚会使消费停止并保留旧断点。即使该事件只改二级索引、无需改写表定义，也适用这条规则。

组装器保留完整的事件顺序，并单独收集其中的 DDL 引用。`isDdl()` 直接判断列表是否为空。确认时仅遍历 DDL 列表，混合事务保持一次交付和一次原子确认。严格订阅在 ROWS 事件进入行循环前检查列位图，NULL 位图仍逐行读取。外库行和只读 `rows()` 不套用严格订阅策略。`rows()` 构造 NamedRow，订阅直接构造业务 Event，二者共用列名映射。恢复 XA 时仍按当前配置逐行重新检查。两处都只检查实际存在的那一侧镜像，INSERT 缺少前镜像、DELETE 缺少后镜像均属正常。行事件的语句结束标志统一决定表映射和原始 SQL 的清理时机。

<a id="boundary-design"></a>

### 事务边界

[验收 S280 至 S291](RFC.md#boundary-cases)。空间值正反向回放见 [S351、S352](RFC.md#final-boundaries)。提交时间只作观察和应用过滤，定位仍按 GTID 或文件物理边界进行。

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

对有声明长度的组按物理位置核对。载荷内所有事件共享外层位置，使用 payloadLast 判断是否恰在最后闭合。P0、自然读完的 P1、下一组头和轮转不能切断活动组。用户主动停止不强制扫描剩余流。SchemaVerifier 复用状态转换，另行约束采集期间的事件白名单。GTID 集合的重复、匿名及缺口检查仍由 GtidProgress 负责。原始事件和纯物理定位保持轻量，独立字段片段不要求完整组。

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

例如 A、B 已准备，C 单阶段提交，随后 B 回滚、A 提交。三笔均有订阅事件时，回调顺序为 C、B、A。确认 C 后 A、B 仍待决，确认 B 后只剩 A，确认 A 后待决集为空。见 [XA 交错提交与回滚用例](tests/Integration/XaTest.php#L358)。

状态描述日志段的结束方式。非事务表的修改可能在回滚后仍生效，也可能出现在独立的日志段。调用方可从 DML 事件的 `getSchema()->engine` 读取当时的引擎。订阅交付时不按引擎删行、不自动交换前后镜像或生成反向 DML，也不拼接独立的日志段。源端未记录的回滚无法交付。语句结束、心跳、XA END 和回滚到保存点均不代表最终结果。

混合引擎事务的验证要分别保存源表最终行、实际日志组和 CDC 回调三份结果。对照每组的错误码、GTID、XA 标识和结束位点，不能仅从客户端发出的 ROLLBACK 推断回调次数。两个版本的 MyISAM 样本在 XA ROLLBACK 后均留下普通 COMMIT 组，按日志交付 COMMITTED，不追加 XA 回滚回调。离线验证与实机采样分别见 [S21 至 S24](RFC.md#rollback-cases) 和 [S36](RFC.md#engine-cases)。

### 如何区分两条 XA 回滚路径

先检查当前日志段的状态，再决定是否访问 [XaStore](src/Storage/XaStore.php)。状态判断不能依赖 SQLite 查找是否成功。

1. 当前段有 XA START 和匹配的 XA END，未 PREPARE 就读到同一标识的 XA ROLLBACK。组装器直接结束本段，`getPrepareGtid()` 为 `null`。只确认当前位点，不调用 `restore()` 或 `forget()`。缺少 END 或标识不一致则停止。
2. 读到独立的 XA 结束段，当前没有活动分支。必须恢复已持久化的准备段。已确认订阅行数为零时自动略过业务回调。查无记录时进入[缺失决策](#phase1)，未获明确授权则报 `XA_NOT_FOUND`。载荷损坏一律报 `INVALID_XA`，禁止跳过。
3. 起点之前已准备的分支也遵守第二条规则。`XA RECOVER` 可以发现分支标识，无法补出准备段的行与涉库范围。即使怀疑仅涉及外库也不能直接跳过。[S16](RFC.md#scenarios)、[S24](RFC.md#rollback-cases)、[S25](RFC.md#review-cases) 分别检查起点、记录完整性和本段状态。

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

<a id="missing-xa"></a>

### 独立终态缺失准备段

**独立结束段。** 订阅使用 [`setOnMissingXa()`](#subscription-callbacks) 注册的决策，专门处理找不到对应准备记录的独立结束段。`SubscriptionSession` 在恢复准备段这一步区分查无记录和载荷损坏。只处理该次读取明确返回的 `XA_NOT_FOUND`，不在整个回调或确认流程外捕获同名异常。普通订阅仍走[原交付流程](#transaction-status)。

`onMissingXa` 可读取 XID、终态、结束段 GTID（匿名时为 null）、文件和位置。事件列表为空代表准备段不可得，没有证据说明订阅库零行。应用据此决定是否放弃这一段，处理回调本身也可能因确认失败而重试。它与业务回调互斥，同样持订阅锁且不持 SQLite 写事务。业务回调返回 false 仍确认，决策回调返回 false 则停止。

**确认分支。** `CheckpointStore::advance()` 对已恢复准备记录的独立结束段执行 `XaStore::forget()`。显式跳过须走仅更新位点的分支，复用旧位点匹配和事务结束时冻结的边界。不能尝试删除不存在的记录，也不能忽略正常删除失败。无需占位记录、长期忽略名单或源端 XA 操作。语义见 [S61 至 S63](RFC.md#phase1-cases)。

- 订阅和跳转的缺失决策共用事务处理逻辑。区分真实空记录与缺失。只比较结果是否严格等于 true。订阅时先合并确认未刷新的完整事务及核准的结束段，再响应停止。拒绝或异常绝不触发尾部刷新。

<a id="delivery"></a>

## 8. 事件交付与进度确认

<a id="subscription-callbacks"></a>

### 订阅回调的注册与生效时间

[公开签名和示例](RFC.md#subscription-callbacks) · [验收 S192 至 S197](RFC.md#subscription-callback-cases)

**实例注册。** [MysqlCdc](src/MysqlCdc.php) 分别保存事务处理、缺失 XA 决策、断线决策和换源通知。各 setter 接收 callable，内部使用 `Closure::fromCallable()` 统一保存，返回 `$this`，声明返回类型 `static`。每种回调只有一个位置，后一次设置覆盖前一次。`setOnMissingXa(null)`、`setOnDisconnect(null)` 和 `setOnSourceChanged(null)` 清除对应注册。回调不进入 Config 或 SQLite，不引入监听器列表或事件分发器。

**一次订阅。** `subscribe(StartupMode $mode = StartupMode::AUTO): void` 进入时先检查 `setOnTransaction()` 是否已注册。缺失则抛 `LogicException`，不取锁、不打开存储或连接、不进入重连决策。随后在首次可能让出协程前复制配置，由 Runner 持有本次配置和 serverId，回调引用统一保存在 [SubscriptionOptions](src/Runtime/SubscriptionOptions.php) 中。固定的是回调选择，闭包引用的业务对象仍可自行更新状态。

| 调用位置 | 使用的回调 | 生命周期 |
|---|---|---|
| `SubscriptionSession::subscribe()` | 本次固定的事务回调、缺失 XA 决策 | 所有重连尝试复用，交付及确认遵循[事务契约](#transaction-status) |
| `SubscriptionRunner` 与 `SubscriptionSession` | 本次固定的[换源通知](#source-notification) | 在活动源变化或已确认源变化后同步调用 |
| `SubscriptionRetry::decide()` | 本次固定的断线决策 | 仅源端传输故障可调用。选择其他候选时也沿用同一决策 |
| `Seek::run()` | 只使用本次跳转显式传入的缺失 XA 决策 | 仅该次跳转有效。跳转入口不接收业务回调，不读取或覆盖实例注册 |
| 管理操作及只读入口 | 不使用订阅回调 | 复用启动和扫描逻辑，错误直接交给调用方 |

**下一次订阅。** 运行中调用 setter 只改实例上的注册。正常停止或异常退出时释放本次会话、监控和订阅锁，保留最新注册。下一次显式调用重新读取注册并创建独立的重试状态，启动模式取本次参数。开发期不保留旧签名的参数分派。协议解码、SQLite 断点格式和确认时机均不变。

<a id="consumer-modes"></a>

### 两个消费入口（S276、S277）

Runner 持有连接、换源和重试决策，传入 StreamStart 的原断点与实际读取快照。订阅使用 SubscriptionOptions 的回调。换源在首组成功处理后才重置连续失败次数，同源在首次收到有效物理进展或心跳时重置。Seek 限定扫描范围并最终发布工作库。两条路径共享物理连续性、资源限制、完整事务组装和异常退出语义，跳转无法传入业务回调。

运行层调用 subscribe 或 seek 入口时选择消费目的，向事务组装器只传递是否收集普通行。两种模式都校验完整日志、应用 DDL、保存 XA PREPARE。CheckpointTracker 根据消费目的决定是否累计普通批次。XA 终态由会话决定是否提供缓冲区，XaStore 始终检查限额、分块顺序、摘要和镜像。只有完整通过后才可交付或清理分支。

TransactionMetadata 只记录日志组来源、跨度、时间及依赖。Transaction 保留状态、XA 标识、事件集合和原有访问方法。恢复准备段复用终态元数据。会话依次处理 XA、按需回调、确认。仅明确授权的缺失分支走单独确认入口，保留处理计数且不删除分支。正常零行终态仍删除分支。回调异常直接退出，正常停止只刷新完整组。DDL、XA 和位点的写入仍由 CheckpointStore 原子完成。

### 从结束段到本地确认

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
    C -->|写入失败| X
    F -->|写入失败| X
    J -->|写入失败| X
```

- 两种最终结果执行相同的行镜像检查和确认规则。遇到未知事务边界、无法安全处理的结构变化或镜像校验失败时停止。独立 XA 结束段缺失准备记录时不能当成空分支。
- 回调期间持有订阅锁，不持有 SQLite 写事务。回调内读取的是上次已提交的断点。订阅层只同步调用一次业务回调，忽略其返回值。抛异常会中断交付，正常返回后按[断点策略](#checkpoint-tracker)处理。异步工作由调用方负责，见 [RFC 确认规则](RFC.md#rollback)。
- 默认对有事件的事务在回调成功后立即确认。两阶段 XA 只在结束段确认时删除准备段。外库 XA 也保存空的准备记录，以便识别结束段。
- 普通空事务只保留末笔边界，累计 1,000 笔或首笔等待满 1 秒后在事件或心跳上刷新。也可合并到下一次立即确认或已验证的轮转。只使用完整事务结束时冻结的位置、时间和 GTID。
- 回调中调用 `stop()` 后正常返回会先确认本笔。其他协程请求停止时，下一次处理事件可退出，正常退出会刷新已完成的事务，丢弃尚未交付的部分。停止不会抢占执行中的回调。

<a id="checkpoint-tracker"></a>

### 跟踪处理进度与持久化边界

断点跟踪器按[状态模型](#refactoring)区分 P、C。交付、处理和确认可能发生在三个不同的时点。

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
2. [CheckpointTracker](src/Runtime/CheckpointTracker.php) 维护位置、事务时间、末笔 GTID、可选的集合进度与源地址、计数和单调时钟期限，不持有待写事务对象。普通非空事务按配置计数，空事务独立计数。取两组首笔到期时间的较早值，任一组达到条件都只写一次，随后清空两组。心跳或半笔事务只能触发检查，不提供新的确认位置。回调期间不持有写事务，不使用后台协程。
3. DDL、XA 各阶段、批准跳过的缺失结束段及已确认文件头直接从最后落盘位置推进。写入前不单独刷新前序 DML。已有准备段与位点同事务删除，批准缺失时只更新断点，保留其他准备段。使用 WAL 和 FULL 同步级别。批次扩大故障后的重复交付范围，不提供下游恰好一次保证。
4. 跳转工作库由 CheckpointStore 标识。只读普通 DML 和空事务时不写工作库断点，也不因计时和正常结束补写。两种跳转的 DDL、XA、明确跳过的缺失结束段和轮转仍按顺序提交工作状态。纯二级索引 DDL 更新工作位置，不复制表结构。会话把最后完整事务的时间和 GTID 交给 [Seek](src/Runtime/Seek.php)，正式断点取目标前 B。GTID 跳转第二次读取时复核目标组，文件跳转在同一次读取中验证目标组，验证成功后才允许发布，工作库的中间位置不作为正式起点。验证结果见 [S111 至 S120](docs/verification-history.md#checkpoint-results)。

仅同步已提交事务的调用方可以直接过滤回滚。下面的示例假设业务允许忽略所有回滚段。涉及非事务表时，应根据实际业务规则逐行判断。

```php
$cdc->setOnTransaction(static function (Transaction $tx) use ($sync): void {
    if ($tx->isRolledBack()) {
        return;
    }
    $sync($tx);
})->subscribe();
```

<a id="storage"></a>

## 9. SQLite 提交和崩溃恢复

[CheckpointStore](src/Storage/CheckpointStore.php) 使用本地 SQLite、WAL 和 `synchronous=FULL`。更新位点时按源 UUID、旧文件名和旧位置匹配唯一记录。匹配失败回滚整次写入，防止过期的内存状态覆盖已提交进度。

| 表 | 保存的内容 | 更新时机 |
|---|---|---|
| `cdc_checkpoint` | 单行，源、订阅库、下一读取位置、last_gtid、时间、大小写模式和库级元数据 | 每次实际确认 |
| `cdc_schema` | 每表一行，有序列定义、主键和解码元数据 | 初始化、重置及受影响的 DDL。普通 DML 不重写 |
| `cdc_xa_transaction` | 每个待决分支一行，准备段 GTID、文件和起止位置、版本头、计数和摘要 | 两阶段 PREPARE 插入，结束段确认时删除 |
| `cdc_xa_chunk` | 按 xid、sequence 定位，存放含校验摘要的二进制事件块 | 与分支头和位点同事务写入或删除 |

SQLite 的普通位点 UPDATE 只在当前写连接内复用。带结构头的更新单独准备，两者都检查原 UUID、文件和位点，写事务失败或关闭连接时释放缓存语句。XA 恢复逐块校验。订阅构建独立集合，跳转时校验后直接释放该块。回调前结束 SQLite 读取，不能依赖回调后的分支记录继续遍历。

表定义通过 `SnapshotCodec::encodeTable()` 与 `decodeTable()` 往返，DDL 确认和 XA 准备共享有序列及表元数据的表示。断点使用 v12，不迁移旧格式。XA 载荷使用 v7。结构在块内复用，来源 SQL 按语句跨块共享，按表提取浮点列名。仅将镜像中存在且非 NULL 的浮点值用 `pack('e')` 保存，恢复时按相同列名读取 8 字节小端 DOUBLE。由此消除 PHP 序列化浮点文本造成的舍入，同时保持 BLOB、普通字符串、NULL 和缺列原样。开发阶段只实现当前格式的读写。版本字段用于防止误读，遇到不匹配的记录就停止，不切换到旧解码逻辑，也不自动迁移或重置。独立的 XA COMMIT 和 XA ROLLBACK 都恢复准备段并校验载荷摘要、结构和行数，处理成功后才在同一 SQLite 事务中删除准备段并推进位点。本段直接回滚不涉及待决表。监控接口仅取头部，不读取全部行。

| 中断时刻 | 下次恢复会发生什么 |
|---|---|
| 读到一半或 DDL 只在内存中生效 | 从旧位点重新组装，使用旧表结构 |
| PREPARE 写入中断 | 准备段与位点一起回滚或一起提交，恢复时分别重读或等待结束段 |
| 业务已写入下游，本地尚未提交 | 可能重复回调。两阶段 XA 保留准备段，本段直接回滚从旧位点重新组装 |
| XA COMMIT 或 XA ROLLBACK 已在本地确认 | 位点已越过结束段，待决记录已经删除 |
| 只收到目标文件名，还未验证文件头 | 仍从旧文件恢复，不能提前清理旧文件 |

本地提交与外部业务写入没有共同事务。下游可在自己的业务事务中同时登记结束段 GTID 和处理结果。匿名事务可在同一连续日志历史内用源 UUID、文件名和结束位置识别。源端重建或显式重置后，需要重新核实去重范围。

### 读取快照与管理待决分支

读取断点、位置或待决 XA 时，存在性判断和本次查询共享 SQLite 读事务。一次调用观察一个快照。多次调用之间允许新的提交。

**独立进程查询**　`MysqlCdc::getCheckpointPosition()` 通过 CheckpointStore 的只读连接取得 `cdc_checkpoint` 单行的源 UUID、文件和偏移，返回已有的 BinlogPosition。存在性检查与投影共用一个读快照，避免并发清空或重置时拼接不同版本。文件、表或记录不存在返回 null，位置超出物理范围报 INVALID_POSITION，SQLite 异常沿用 STORAGE_ERROR。无需订阅锁、源端连接或本地缓存。只查位置不验证恢复能力，完整读取仍走 loadSnapshot。运行态查询沿用 getState()。见 [S353、S354](RFC.md#final-boundaries)。

`forgetPendingXa(string $xid): void` 在订阅锁内按查询返回的 XID 原串原子删除单条本地准备记录，不解析其他写法，不执行源端命令、不改变位点。重复 PREPARE 仅对 XID 唯一性冲突报 `XA_ALREADY_EXISTS`，不覆盖旧值。待决查询从分支头返回 `payload_bytes`，不解码行。结构刷新后旧 XA 的 SQL 仍用历史列名，目标结构由调用方核对。

<a id="vacuum"></a>

### 手动回收 SQLite 空间

`MysqlCdc::vacuum(): void` 复用 `manage()` 的实例占用检查和订阅锁。由调用方在维护窗口显式调用。`stop()` 只发出停止请求，须等订阅返回或只读生成器释放锁。锁冲突沿用 `SubscriptionLockedException`。不在确认、重连、清空、重置或 XA 清理路径中自动执行。

1. `CheckpointStore` 在锁内检查 `sqlitePath`。文件不存在时直接返回。已有文件即使经过 `clear()`，仍可整理。无需查询源端、加载表结构或解析 XA。
2. 在独立的本地可写连接上直接执行 `VACUUM`，不套用断点写入事务。整理期间保留断点、结构、时间、GTID 和所有待决分支，不顺带删除记录或操作临时目录。
3. SQLite 失败沿用 `STORAGE_ERROR`，不进入断线重连。退出时关闭连接并释放本次持有的锁。成功与否不按主文件或 WAL 的字节变化判断。验收见 [S162](RFC.md#vacuum-cases)。

<a id="phase3"></a>

## 10. GTID 定位、跳转与主备切换

单个 GTID 用于在同一源定位管理操作的目标。[GTID 集合](#failover)描述已覆盖的历史，换源时用于申请未覆盖的组。

管理入口只负责构建新的恢复状态，返回 `Checkpoint` 后释放锁。`subscribe()` 不增加起点参数。设 C 为原断点，H 为操作开始时固定的源端日志末尾，目标 GTID 的完整日志组占据区间 `[B, E)`，其中 B 指向该组的 GTID 事件，E 指向结束事件后的下一读取位置。所有位置均含文件名。只在 H 以内查找完整目标，后续写入不延长查找范围。

```mermaid
flowchart TD
    A{"管理操作"} -->|按 GTID 跳转或重建| B["在固定上限 H 内定位并核验完整目标组"]
    A -->|按文件位置跳转| F["同源检查并核对 B 的范围"]
    F -->|B 等于 C| K["返回原断点"]
    F -->|B 大于 C| P["扫描并演进 C 至 B 的前缀"]
    B -->|跳转且 B 等于 C| K
    B -->|跳转且 B 大于 C| P
    P --> V["在此前缀流上继续核验目标组至 E，不交付目标"]
    V -->|通过| Q["原子发布 B 和前缀的结构、集合及待决分支"]
    B -->|指定组后重建| R["重新采集，核验 E 至 P0 和采集窗口"]
    R -->|通过| S["发布 E、适用的结构和空待决集"]
    F -->|无效或倒退| X["保留原状态"]
    B -->|失败| X
    V -->|失败| X
    P -->|失败| X
    R -->|失败| X
```

### GTID 跳转与指定组后重建共用定位规则

复用复制连接、物理事件校验、轮转连续性和 GTID 解码。定位按 GTID 中的 UUID、可选标签和序号完整匹配，不能假设所有组都由当前实例产生。GTID 标识日志组，XA 准备与终态分别定位。匿名事务仍按原顺序参与扫描。查找上限依据文件及位置判断，心跳不能代替物理事件或证明一组已结束。

[GtidLocator](src/Runtime/GtidLocator.php) 从目标 GTID 事件的物理起点 B 加上 `transaction_length` 得到 E，校验 E 不超过本次读取上限，并读到恰好结束在 E 的事件。长度缺失、越界或提前遇到下一组均停止。普通与带标签的组分别读取长度字段，格式参见 [MySQL GTID 事件](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/control_events.cpp#L437-L545)。不能把遇到的第一条 QUERY 当成整组结束，尤其要覆盖 DDL 和行混合的组。不能证明完整边界、日志断档或目标不可达时停止。定位结果是 完整 GTID 及其物理边界 B、E。

普通和带标签的组头已由协议层验证。[GtidIdentifier](src/Binlog/Gtid/GtidIdentifier.php) 直接使用 sid、tag 和 gno，供 GtidProgress、GtidBaseline、GtidHandoff 共用。外部指定的 GTID、持久化文本和集合文本仍走文本解析。

GtidLocator 在查找阶段允许用文件头缩小范围。命中后必须在本文件内完成，排除 STOP、轮转、另一 GTID 和错误终点。支持的物理组尾类型为 QUERY、XID、XA_PREPARE、TRANSACTION_PAYLOAD。后三者提前出现也必须停止。QUERY 可能是组内 DDL，仍以声明长度为准，不要求解析目标 DDL。未提供长度、目标超出 H 或确实未找到报 INVALID_POSITION。损坏的长度编码报 BinlogException，保留驱动异常作为前因。遇到无法判断的历史 QUERY，由 SchemaVerifier 将 SchemaException 转为附文件和下一位置的 BootstrapException。

### 从既有状态前移

`seekToGtid(string $gtid, ?callable $onMissingXa = null): Checkpoint` 要求原断点有效且 B 不早于 C。查找前核对订阅身份、文件和位置范围。把 C 的快照和待决记录作为独立演进的起点。在 `[C, B)` 复用原有结构演进、事务组装与 XA 规则。按完整日志组或轮转更新工作状态，不交付业务事件。C < B 时从 C 直接读取，在 B 冻结状态，继续校验到 E 并核对完整 GTID、组长度和起止边界，但不得把目标组的 DDL 或 XA 提前应用到候选状态。

- 普通 DML 不投递。DDL、库级状态、外键检查、表名归属与正常消费相同。未支持的 DDL 中止操作。
- PREPARE 保存历史载荷。独立结束段必须有完整准备记录，校验后只从候选状态移除。`seekToGtid()` 对缺失记录复用[缺失决策](#missing-xa)，只取本次显式传入的 `$onMissingXa`。省略时即使实例已注册订阅决策也报 `XA_NOT_FOUND`。仅布尔 true 允许继续，损坏始终停止。所有决策只影响候选状态，失败重试可能再次询问。目标恰为结束段时，应保留它将使用的准备记录。
- 选择独立临时 SQLite 保存演进状态，避免全部待决 XA 同时加载到 PHP。扫描期间不占用正式库写事务。最终以原断点为条件，在正式库同一写事务中更新位置、合并结构增量及待决分支。跳转工作库的按需初始化见[工作库发布规则](#seek-cost)。临时库只作工作副本，不通过重命名覆盖运行中的 WAL 数据库，也不作为恢复来源。

目标就是下一组时无需提前消费。若 GTID 位于 C 以前或在 H 以内找不到，返回定位失败，不回退、不转为最新起点。验证见 [S73 至 S75](RFC.md#phase3-cases)。

Seek 负责在同源已确认位置和固定日志上限之间演进。GTID 先定位再复核。文件跳转已知目标起点，沿原流读至组头，复用组长度和组尾验证，仅文件模式接受匿名组头，不为其构造 GTID。目标组只读边界，不执行它的 DDL。只有前缀完整、目标有效才发布工作库。位置相同直接返回。

GTID 定位后的复核流、文件跳转的单次扫描流均先由历史层校验，再按文件和位置截取前缀。目标组由同一历史流核对物理连续性，边界对象复核组身份、长度和终点。前缀迭代完毕才可发布。心跳不能充当物理边界。

<a id="reset-after"></a>

### 在指定日志组后重建

`reset(?string $afterGtid = null): Checkpoint` 省略参数时继续走现有最新起点路径。指定 GTID 时无需旧断点。用户明确放弃至 E 为止的日志，包括该组、不再沿用的结构以及全部旧准备段。允许重新读取仍保留的历史，不保证任何历史位置都能与当前结构配对。

1. 在同一源的保留日志中定位完整目标。只要求能校验目标组边界，不要求使用 SchemaRepository 演进被放弃的 DDL。重置不提供对日志损坏或截断的绕过。
2. 采集前后分别记录 P0、P1，核对源身份、库名和大小写模式。采集后重新读取日志清单，供 E 到 P0 的轮转检查使用，定位上限 H 保持不变。P0 不早于 H。对 `[P0, P1)` 应用现有采集窗口检查。应用启用的级联外键检查同样生效。
3. 另外校验 `[E, P0)` 的历史连续性和结构适用性，包含定位期间 H 之后新增的日志。明确的行事务、XA 控制和确认不影响订阅结构的事件可经过。发现相关 DDL、影响范围不明或无法证明结构稳定时拒绝发布。即使后来改回相同结构，中间行也可能使用别的版本。未写入日志的结构变化由调用者确认。
4. 使用 E、最新采集的适用结构和空待决集原子重建。E 之后的日志只用于验证，不能当作已经消费。准备段在 E 之前、终态在 E 之后的分支，由下一次 `subscribe()` 按[缺失决策](#missing-xa)处理，不能伪造空准备段。

重置时 E 至 P0 的结构检查与 P0 至 P1 的采集窗口使用不同规则。从 E 直接开始一次有界扫描，必须准确经过 P0 才能切换窗口规则。P1 只作验证，发布时仍用 E。禁止将 H 随新清单向后移动。跳转时，目标之前的确认只写工作库。发布后即使清理失败也不能把已提交的状态报告为失败。锁保留未清理文件的登记，下一次获取锁重试，旧登记未清除时拒绝登记新文件，始终释放锁。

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

先以顺序扫描为对照，记录文件数量、扫描字节、定位耗时和内存。[PreviousGtids](src/Binlog/Gtid/PreviousGtids.php) 读取[文件头集合](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_gtid_set.cc#L1279-L1362)。优先探测最新文件，再按[文件头二分策略](#header-search)筛选候选。文件头不可靠时回到逐文件验证。文件头只用于缩小定位范围，不能替代前缀演进、历史结构适用性检查或目标复核。验收见 [S79](RFC.md#phase3-cases)。

<a id="header-search"></a>

### 文件头定位与顺序扫描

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

<a id="seek-cost"></a>

### 工作库按需写入与发布

工作库继承正式库的起点，独立记录 XA 增量与删除标记。没有需要持久化的结构变更时复用原结构，不读取工作库的全量结构，不改写正式表定义。首次基表写入在当前事务内建立 `cdc_schema_delta`，按规范化表名覆盖最终定义，NULL 表示删除。连续改列、先删再建或交换名称都按日志顺序写增量。纯视图或库默认值变化只更新工作库结构头。正式库仍为 v12，不保存增量历史。

组装返回断点时，在旧断点数组上按增量合并列和表元数据，保留未变表并核对最终表数。发布先按旧 UUID、文件和位置核对，独立更新结构头，删除带标记的名称，按增量顺序插入或更新定义，同时合并 XA 和进度。只有正式库参与这次写事务。失败全部回滚，工作库不参与恢复。

```mermaid
flowchart TD
    A[起点和历史结构] --> B[按序处理目标之前的完整组]
    B --> C[工作库保存结构头、表增量与 XA]
    C --> D{目标复核成功}
    D -->|否| E[丢弃工作库]
    D -->|是| F[起点加增量组成返回断点]
    F --> G[核对旧位点并合并结构、XA 和进度]
    G -->|提交成功| H[返回新断点]
    G -->|失败| E
```

跳转和订阅共用 XA 分支来源选择、限额、块解码、计数、摘要和镜像验证。仅正式交付需要恢复事件集合。跳转遇到终态只保留结束段，验证后按 XID 清理。准备段仍按原缓存策略保留，缺失授权和零事件准备段分别处理。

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

CheckpointStore 持有可选的 SeekWorkspace。它与工作库写连接同寿命，管理继承视图、删除标记、重复准备检查及结构增量发布。先检查本地记录，命中后即使块损坏也不能回退查询旧分支。结束继承分支后其标记保留到发布，允许 XID 在本地重用。写入仍由 CheckpointStore 统一控制事务。

- 跳转在正式 SQLite 文件所在目录独立暂存，锁文件登记随机后缀 `.seek.<32 位十六进制>`。释放锁时清理工作库及其附属文件，若进程中断，下次持锁者只清理已登记的文件。XA 部分只记录新准备段和旧记录删除标记。按临时新增、删除标记、原库的顺序读取。原分支结束后同名重用不能使已删除的旧载荷重新可见。
- 最终将暂存文件通过 ATTACH 作为只读来源。正式库一个写事务内核对原断点、按标记删除旧 XID、用 INSERT SELECT 合入新记录并更新结构和位点。WAL 下不依赖跨库写事务的原子性，避免载荷经过 PHP 全量复制。临时文件永远不是恢复依据。指定起点重置要求当前目标库存在，无法采集时不发布。

对应验收见 [S81 至 S90](RFC.md#review-xa)。

另见 [S210 至 S218](RFC.md#seek-cost-cases)。

<a id="failover"></a>

### GTID Set 与主备切换

[调用契约](RFC.md#failover) · [S163 至 S185](RFC.md#failover-cases) · [V10](RFC.md#failover-workload)

#### 一份断点，一条复制流

默认文件模式保留现有路径。启用 GTID 模式后，订阅仍独占一个 SQLite 文件。配置中的地址代表同一条可信复制历史的不同读取入口。应用或集群管理系统负责选主、隔离旧主、确认候选可以提供完整且顺序一致的变更。CDC 不执行选主、提升、反向同步或双流合并。普通运行期间不连接备用节点，重试前关闭旧复制连接。

```mermaid
flowchart TD
    L["固定本次订阅回调与配置，取得锁并加载断点"] --> A["选择本轮地址，连接并核对源端"]
    A -->|无断点且 AUTO| N["采集并验证结构，GTID 模式重建 D0，原子保存起点"]
    N --> F["按当前节点的文件位置直接续读"]
    A -->|已有断点| U{"实际 UUID 与断点相同？"}
    U -->|是| F
    U -->|否| G{"已启用 GTID 且有可信集合 D？"}
    G -->|否| X["停止，保留旧状态"]
    G -->|是| V{"检查候选 E 和 Purged"}
    V -->|NEXT 选源中且落后，仍有候选| T["关闭候选连接，选择下一地址"]
    T --> A
    V -->|日志缺失或不能继续选源| X
    V -->|通过| D["核对复制会话身份，发送 D"]
    D --> B["从首个未覆盖 GTID 建立本地物理边界"]
    B --> C["按历史结构解码并按确认策略提交"]
    F --> C
    C -->|处理成功| O["继续消费当前节点"]
    O -->|下一个完整组| C
    O -->|传输中断| R
    C -->|源端传输中断| R["关闭连接，丢弃未确认进度，按断线策略处理"]
    A -->|传输中断| R
    R -->|RETRY| A
    R -->|NEXT 且仍有候选| T
    R -->|STOP、拒绝或无候选| X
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

#### 从 binlog 重建起始 GTID 集合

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
5. 首次建点和无参重置只发布 P0 对应的结果。窗口 `[P0, P1)` 内的组和扫描期间新增的组都留给正式流。准备组在 P0 以前、终态在 P0 以后的分支按 `onMissingXa` 处理。指定 GTID 重置另按[指定组后重建](#reset-after)验证结构适用性。

**失败与成本**　有界扫描提前收到正常 EOF 按 `HISTORY_MISMATCH` 处理。订阅建点期间的传输故障按 INITIALIZE 决策。发布前重试须丢弃部分集合，重新采集，不能跨尝试拼接结构或进度。发布成功后，恢复时从 SQLite 加载 D，无需再次重建。一次成功建点处理的文件前段为 `P0.position − 4` 字节，另计窗口检查和协议开销。即使只解析 GTID，仍须接收行事件的原始字节。见 [S165](RFC.md#failover-cases) 和 [S181 至 S185](RFC.md#gtid-baseline-cases)。

#### 每次确认时保存什么

v12 在两种模式下使用相同的表定义。`cdc_checkpoint` 继续保存物理位置、源 UUID、库、时间、`last_gtid` 和结构元数据，另记录恢复模式、最后确认的配置地址和规范化的 `gtid_set`。地址只含 host、port，不存口令或证书。文件模式集合为 `NULL`，GTID 模式下空集是有效值。直接续读不重新引入摘要、头尾抽样或文件前缀扫描。

- D 为已提交集合。[GtidProgress](src/Runtime/GtidProgress.php) 在会话内维护 D ∪ Δ，Δ 表示已处理但未落盘的完整组。组头先检查匿名与重复，交付前核对标识，文件与 GTID 两种订阅模式均由 TransactionBoundary 核对声明的结束位置。已完成回调、无需回调或获准跳过缺失 XA 的完整组才进入 Δ。外库、被过滤、空组及回滚都必须覆盖。业务回调抛错不登记该组。
- 到达原确认边界时冻结 `D ∪ Δ`、最后完整位置、事务时间及 GTID。仅在实际提交时序列化集合。与 DDL、XA 准备和终态变化一并写入。保持原批量策略，不因读取单条事件或收到心跳增加 SQLite 写入。普通轮转不添加 GTID。
- SQLite 更新条件核对**原持久化状态**的源 UUID、文件和位置，写入值取本次完成组的真实节点及文件坐标。不能用 B 的 UUID 匹配仍属于 A 的旧记录。提交成功后工作集合即为新的 D。提交失败或断线保留上次完整状态，下游按原始结束段 GTID 去重。
- [XA 准备和终态使用独立 GTID](https://dev.mysql.com/doc/refman/8.4/en/xa-restrictions.html)。跨节点时按 XID 恢复已保存的行、列序和准备 GTID，不能要求两个日志段的文件位置或来源 UUID 一致。终态回调成功后，删除分支和纳入终态 GTID 同时提交。恢复缺失与载荷损坏沿用不同错误路径。

<a id="gtid-handoff"></a>

#### 切换时才检查候选

`subscribe()` 与[管理入口](#source-address)共用初选规则。候选按主地址、备用列表排序并按 host 和 port 去重。`RETRY` 固定当前地址，`NEXT` 选择尚未尝试的地址。先释放上次连接，保留订阅锁。通过 VIP 接入时每次都验证实际 UUID。当前地址健康时，旧主重新上线不触发任何动作。

1. 同 UUID 复用 C 的文件和下一读取位置。缺文件或越界仍报错，不自动绕过。不同 UUID 仅允许已启用集合模式的 `subscribe()` 执行下列步骤。手动重建起点是独立操作。
2. 检查候选 `gtid_mode=ON`、二进制日志、ROW、行镜像等原约束。GTID 模式统一核对记录上游事务的开关。读取候选 UUID、已执行集合 E 和已清理集合 Purged。先检查 `Purged − D`，非空时缺少必要日志，停止。再检查 `D − E`，非空时节点落后或历史分叉，记录差集并关闭该连接。只有本轮已获准 `NEXT` 才继续选其他地址，否则向上报告，等待部署方处理。不得把落后节点的 E 写入 D。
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
    S->>B: 检查身份、E 和 Purged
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

#### 与管理操作的交叉约束

本段的 B、E 沿用[跳转](#phase3)中的记号，分别为目标组起点与终点。候选资格检查中的 E 表示已执行集合，仅用于集合比较。

- `seekToGtid()` 从 C 的 D 开始，在跳转工作库内按 `[C,B)` 合入每个完整组。目标组复核到 E 时不得把目标加入候选集合。工作库省略普通 DML 位点写入时仍累积集合增量。发布 B 时原子替换，C 等于 B 时集合不变。
- `reset(afterGtid)` 在定位目标文件时按[共用重建规则](#gtid-baseline)同步累加至 E，复用定位时从文件头开始的扫描，不再为集合重读目标文件。各候选文件分别以自身文件头初始化，只保留命中目标的结果。后续从 E 到 P1 的结构检查不再增加集合。

<a id="source-address"></a>

### 管理选址与断线归因

[地址契约](RFC.md#management-address) · [S370 至 S377](RFC.md#source-address-cases)

`SubscriptionSources` 集中处理初选。每次独立操作在持锁并加载快照后选一次，订阅仅在首次选择时使用同一规则。后续订阅尝试重新读断点，但保留当前候选下标和已访问范围，否则 RETRY 或 NEXT 可能跳回原节点。`Bootstrap::load()` 只读取并校验快照，避免重载时重做选址。

```mermaid
flowchart TD
    A["固定本次 Config 副本，持锁"] --> B{"操作"}
    B -->|本地操作| L["只访问本地"]
    B -->|重置| M["配置主地址"]
    B -->|独立启动、只读、刷新、跳转| C["加载断点并检查模式"]
    C -->|缺少必需断点或模式不一致| X["终止，不发布"]
    C -->|通过| D{"GTID 断点地址仍在主备列表？"}
    D -->|是| E["选用匹配的配置地址"]
    D -->|否| M
    E --> F["固定本次地址，连接并核对源身份"]
    M --> F
    F -->|失败| X
    F -->|沿用断点，同 UUID| G["按同一地址执行，复制连接再次核对 UUID"]
    F -->|首次建点或重置| H["采集并校验新起点"]
```

- `Bootstrap::initialize()` 和 `syncSchema()` 只修改本次操作的配置副本。`MysqlCdc::session()` 建立的复制连接、`Seek::run()` 创建的扫描器及采集连接均沿用选定地址。生成器在迭代开始时确定地址。两种重置不读取旧断点选址。
- `SourceInspector` 对独立操作保持 `allowSwitch=false`。源端配置和 `serverId` 检查通过后，若实际 UUID 与断点不同，报 `SERVER_CHANGED`。`ReplicationConnection` 在发送复制命令前再次核对实际 UUID。两处身份错误都列出配置端点和预期、实际 UUID。独立操作不进入订阅重试，不为选址单独写库，不改变刷新或跳转时的地址字段。
- `SubscriptionRetry` 仅在识别出源端传输故障时把当前尝试的 host、port 按值写入 `DisconnectEvent`。初始连接、扫描与复制流共用这一来源，避免从原始配置或上次提交推测故障地址。候选落后而转向下一节点时，后续错误归属下一节点。选源、异常分类和用户决策分别由现有对象处理。

[换源通知](#source-notification)只报告已经发生的变化。选址和断线决策保持独立，不引入动态地址解析回调、探活任务或额外的持久化字段。

<a id="source-state"></a>

### 运行中的源与确认次数

[查询语义](RFC.md#source-state) · [S378 至 S385](RFC.md#source-state-cases)

`SubscriptionState` 是本次订阅的只读快照。`SourceInfo` 仅保存 host、port 和源 UUID。只提取配置地址和校验后的身份，不持有 Config、连接、完整断点或事务。查询无需访问 MySQL 或 SQLite。

```mermaid
flowchart TD
    A["加载最近断点，保留前一活动源和两项计数"] --> B["选定候选 B，显示尝试地址"]
    B --> C["检查源端，建立常驻复制流并复核 UUID"]
    C -->|首个有效复制事件，含心跳| D["活动源 B，确认源 A。活动 UUID 改变则通知 ACTIVE"]
    D -->|只有心跳或未提交| D
    D -->|首次写入成功| E{"确认 UUID 改变？"}
    E -->|是| F["更新确认源，计数并通知 DURABLE"]
    E -->|否| G["更新确认地址，DURABLE 次数不变"]
    C -->|传输中断| H["清空尝试地址和活动源，保留确认源及次数"]
    D -->|传输中断| H
    F -->|传输中断| H
    G -->|传输中断| H
    H -->|允许重连| A
```

1. `SubscriptionRunner` 每次选址后登记尝试地址，包括 NEXT 授权后跳过落后节点。`SubscriptionRetry::watch()` 只观察常驻复制流。由 Runner 在首个有效事件到达时发布活动源。此时复制连接已独立核对 UUID。启动时的元数据连接及扫描均不能激活源。
2. 复制流开始、收到首个未覆盖 GTID、首组处理成功、首次落盘是四个不同的时点。换源可在 INITIALIZING 空闲等待，活动源已可见。原有状态枚举、重试计数和 `GtidHandoff` 的交接条件不变。
3. 每个 `CheckpointTracker` 只处理一个来源。`savePosition()` 在 `advance()` 首次成功后返回本轮的确认源，覆盖批量、心跳到期、DDL、XA、轮转和正常尾刷。`SubscriptionMonitor` 以恢复时的确认源为基准，每轮最多计一次 UUID 变化。文件模式没有持久化地址，已确认源为空。
4. 断线决策前取出本轮的落盘位置及写入耗时，再释放跟踪器并清空对外的连接信息。确认源和两项计数保留在 Monitor 中。状态采样不改变计数。重连加载已有断点时不重复计次。订阅退出后释放本次监控，已返回的快照不随之变化。

<a id="source-notification"></a>

### 换源通知与故障边界

[事件契约](RFC.md#source-changed) · [S386 至 S395](RFC.md#source-notification-cases)

`SourceChangeType` 区分两条独立的 UUID 变化记录。`SourceChangedEvent` 只保留类型及两个 `SourceInfo`，不持有连接、断点或业务数据。订阅运行期间没有定时任务和事件队列。

```mermaid
sequenceDiagram
    participant R as 订阅
    participant M as 运行状态
    participant S as SQLite
    participant U as 调用者
    R->>M: 从已确认的 A 建立两项基准
    R->>M: B 复制流首次有效响应
    M->>M: 更新活动源和 ACTIVE 次数
    R->>U: ACTIVE A → B
    R->>U: 交付 B 的事务，未刷盘即断线
    R->>M: 清除对外活动源，记住上次活动源 B
    R->>M: C 复制流首次有效响应
    M->>M: 更新活动源和 ACTIVE 次数
    R->>U: ACTIVE B → C
    R->>U: 交付 C 的事务
    R->>S: 原子确认 C 的位置及恢复状态
    S-->>R: 提交成功
    R->>M: 采样处理完成时间，首组成功重置重试进度
    R->>M: 更新确认源和 DURABLE 次数
    R->>U: DURABLE A → C
```

- **活动变化。** 显式订阅首次恢复时以已确认源为比较基准。之后在同一订阅内保留上一活动源，重试加载旧断点不能覆盖它。同 UUID 改地址只更新基准。`SubscriptionRunner` 让受监控的常驻流停在首个响应，先更新活动源及计数，再在传输异常捕获范围外调用处理器，最后把含首事件的同一生成器交给原消费路径。不得额外读包或重复计量。
- **确认变化。** 每轮至多首次提交可能换源。`CheckpointTracker` 不执行用户代码。登记、跳过、轮转和刷新均在本轮 GTID 订阅首次提交成功时返回 SourceInfo，其余返回 null。提交结果与组是否处理完成分开传递。`SubscriptionMonitor::confirmed()` 与 `streaming()` 分别维护两个比较基准、更新地址、按 UUID 计数并生成事件。Session 在组处理统计及首组重试重置后同步派发。读取快照与断线时不推算或补加次数。已确认次数始终按实际提交计算，不依赖通知是否注册、是否返回或是否采样。SQLite 存储层不调用用户代码。
- **停止与失败。** 通知同步执行，仍持有订阅锁。ACTIVE 中停止时不交付首组，DURABLE 中停止时不预读下一包。业务回调已请求停止时，成功确认仍会通知。任一通知抛错均传播原异常，不进入传输重试路径。提交后的异常不撤销进度。退出后不保留通知进度。

<a id="reconnect"></a>

## 11. 故障分类与重连

重连只重建连接和会话，保留本次订阅的配置、回调与锁。文件模式只重试原址，GTID 模式可按决策进入[候选选择和集合准入](#failover)。

[公开契约](RFC.md#disconnect) · [验收场景 S121 至 S130](RFC.md#disconnect-cases)

```mermaid
flowchart TD
    A["固定配置和回调，取得订阅锁"] --> B["加载或建立起点，核对当前地址和源身份"]
    B -->|通过| C["从已确认状态建立复制流"]
    B -->|传输中断| F
    B -->|确认候选落后| L{"本轮已授权 NEXT？"}
    B -->|其他错误| X
    L -->|是| N
    L -->|否| X
    C -->|正常停止| G["刷新已处理的完整组"]
    C -->|传输中断| F["关闭失效连接，丢弃未落盘进度"]
    C -->|其他异常| X
    F -->|已停止| Z["释放订阅锁"]
    F -->|未停止| H{"持锁执行断线决策"}
    H -->|正常返回且已停止| Z
    H -->|未停止且 true 或 RETRY| B
    H -->|未停止且 NEXT| N{"还有未尝试的候选且未停止？"}
    N -->|是| J["选择下一地址，不覆盖调用方配置"]
    J --> B
    N -->|已停止| Z
    N -->|无候选| X["传播异常，不补写"]
    H -->|无回调、拒绝或抛错| X
    G -->|成功| Z
    G -->|失败| X
    X --> Z
```

- 一次 subscribe 占用一次实例标记和文件锁。每次尝试独立创建复制连接、SubscriptionSession、历史跟踪、结构映射、事务组装和 CheckpointTracker。断线时先关闭本轮连接及 SQLite 句柄，回调等待期间继续持锁。先核对登记的源端异常身份，再检查 stop。已停止时即使未设置决策也正常退出，故障路径不补写。决策正常返回后再次检查 stop，不强行打断协程等待。没有后台重连任务。
- [TransportFailure](src/Protocol/TransportFailure.php) 负责驱动异常分类。[SubscriptionRetry](src/Runtime/SubscriptionRetry.php) 只在启动访问源库及复制流取包范围内登记可重试故障。启动包装保留 BootstrapException 和 mysqli 前因。底层通用异常只识别已知传输错误和明确的服务端断连。mysqli 的 PacketStream 可能用通用异常和错误码 0 表示连接关闭，因此按驱动生成的 I/O 操作前缀识别，升级驱动时需复测。对端发送合法 EOF 时，常驻复制流抛出 `ReplicationEndedException`，有限扫描允许在目标处正常结束，未到目标即结束按历史不连续处理。未知响应直接报错。认证、证书、协议、解码、历史、存储和用户回调失败不重试。网络中断不执行尾部刷新。
- CONNECT 对应连接和握手。INITIALIZE 包括字典查询、源和位点检查与正式复制会话建立。同源收到起始格式描述后进入 SUBSCRIBE。换源前缀保持 INITIALIZE，直到首个未覆盖的 GTID 建立连续流。同源失败次数只在随后首次收到物理进展或正常心跳时清零。换源时按[首组处理规则](#handoff-payload)清零。起始控制包和仅建立 TCP 都不表示恢复成功。
- 读取到已有快照时立即固定后续模式为 RESUME，首次 AUTO 发布快照后也固定为 RESUME。每轮重新读取 SQLite，保持原 serverId，同源时核对位点后从持久化的 C 重新请求。GTID 模式按[切换准入](#gtid-handoff)处理不同 UUID。若断点丢失按 NOT_FOUND 停止。未完成首次建点时仍使用原启动模式。`events()` 和 `rows()` 不参加重连。

协议层按异常对象标记实际建连失败，集中维护驱动错误码、异常类型与 I/O 前缀规则。连接、采集和有限扫描不接收重试决策对象。SubscriptionRetry 只在源端访问边界登记故障并解释用户决策，传递原始异常。连续失败次数由 SubscriptionRetry 维护。SubscriptionMonitor 记录实际重连总数，断开时释放跟踪器并保留最近的落盘位置。

<a id="handoff-payload"></a>

### 换源时的三个进度边界

[MySQL 发送端](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_binlog_sender.cc#L575-L635) 跳过已覆盖组时也可能发送心跳。SubscriptionRetry 只在真实输入上计量。换源有三个时点，不能用收到心跳、建立连接或业务回调次数替代。见 [S260 至 S262](RFC.md#handoff-payload) 和 [S367](RFC.md#evolution-cases)。

| 时点 | 负责对象和动作 | 仍不能做的判断 |
|---|---|---|
| 首个未覆盖 GTID 经校验，从候选前缀转入连续流 | GtidHandoff 返回起点，SubscriptionRetry 进入 SUBSCRIBE | 不能清零失败次数或发布新位置 |
| 首个完整组处理成功 | SubscriptionSession 通知 Retry 重置失败次数和访问记录，包含空组、XA 准备和获准跳过的缺失结束段 | 批量模式下不保证进度已落盘 |
| 候选节点的首次本地提交成功 | CheckpointStore 原子更新 UUID、地址及恢复状态 | 不能将新偏移与旧源偏移直接比较 |

首组需立即确认时，SQLite 提交发生在处理成功通知之前。首组尚未落盘就断线时，下一轮仍从原节点已提交的 D 接续。

载荷检查见[压缩载荷与扩展事件](#extended-design)。

<a id="contract-design"></a>

### 根据失败原因保留异常类型

[故障处置](RFC.md#diagnosis) · [验收 S292 至 S301](RFC.md#contract-cases)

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

## 12. 大事务、缓存与资源边界

宽表的列映射和事务行数组都随列数增大，二进制字段在回调前完整解码。[V09](RFC.md#capacity) 通过跨位图边界的多行和独立大字段事务观察进程内存，同时核对最后一列和实际确认位点。

- 正常运行的内存包括订阅库结构、语句映射、单包、当前事件缓存及块编码副本。完整事务按需转入本地文件。
- 待决分支持久化后不必全部驻留内存。SQLite 文件和 WAL 需要预留空间。等待时间不代表回滚，禁止依据年龄丢弃分支。
- 串行回调会把下游等待时间计入消费延迟。回调再访问源库时可能遇到待决 XA 持有的行锁。回调失败应向上传播，保留可重试的断点。
- 直接续读、大事务峰值和积压分支的验证计划见 [RFC 容量验证](RFC.md#capacity)。当前未承诺生产吞吐量。

<a id="buffers"></a>

### 表选择、事件集合和分块

[公开约定](RFC.md#buffers) · [验收 S145 至 S158](RFC.md#buffer-cases)

```mermaid
flowchart TD
    A[连续物理事件和字节校验] --> B{类型}
    B -->|DDL| C[演进全库结构并保留 DDL]
    B -->|TABLE_MAP| D{表命中}
    D -->|否| E[登记忽略 ID 仍跟踪事务边界]
    D -->|是| F[逐行解码和计数]
    F -->|跳转中的普通行| V[校验并计数，不缓存普通行]
    F -->|订阅或待准备 XA| G[事件缓存]
    C --> G
    G --> H{超过软阈值}
    H -->|否| I[内存集合]
    H -->|是| J[匿名临时文件]
    I --> K{完整组}
    J --> K
    K -->|PREPARE| L[分支头和有序块随断点提交]
    L -->|独立终态| M[逐块恢复并验证完整分支]
    M -->|订阅且非空| N[同步回调一次]
    M -->|订阅且为空| O
    M -->|跳转| W[只处理工作库分支及进度]
    K -->|订阅普通非空组| N
    K -->|跳转中含 DDL| W
    N --> O[按确认策略落盘]
```

1. 在 TABLE_MAP 使用订阅库的名称归一化规则。与外库共用忽略映射，未知 ID 继续报错。DDL 始终作用于整库。先计物理跨度，再按命中行和 DDL 计事件数。跳转普通行省去具名行对象和缓存，仍验证字段、镜像和限额。XA 在准备时固定行集合，恢复不再次过滤。
2. 软阈值按事件固定开销、字段数量和字符串字节估算，独立于日志硬上限。小事务保留内存数组。溢出后按块顺序追加，块按约 256 KiB 的估算开销拆分，单行可单独超出目标。DDL 对象保留内存引用，混合事务按原位置读取。事件集合只读，数量直接取计数。逆向从末块向前处理，使用相同的缓存策略构建独立结果，全部成功后返回。
3. 在指定本地目录排他创建随机文件，立即 unlink 后再写数据。每块含首尾长度、续用来源偏移和校验摘要，迭代器独立定位。强杀后由系统回收打开的匿名文件。只有最后一个集合或迭代器释放后文件才真正关闭。不通过文件名重开，不清扫目录，不复用 GTID 跳转工作库。文件出错停止，正式恢复只依赖 SQLite 和源端日志。
4. 临时文件和 SQLite 中的 XA 事件块复用编码，编码后直接写入，不压缩，也不提供压缩开关。每块保存结构和有序行，跨块来源沿用[语句共享规则](#statement-cache)，浮点按二进制往返。XA 头记录版本、时间、行数、块数、字节数及分支摘要。恢复先检查限额，再按连续序号核对各块、总量和分支摘要。损坏不能降级为缺失。零行分支有头无块。准备写入、结束删除及管理操作均由 CheckpointStore 在原有 SQLite 事务内完成。工作库按头的来源读取原库或本地块，正式发布先删除已结束旧分支再合并新头和块，允许重用 XID。

本地分块用于限制事务在内存中的驻留量。调用方负责为 `tempDir`、SQLite 和 WAL 预留磁盘空间并监控积压。临时文件或 SQLite 写入失败时停止，保留最后持久化的恢复状态。MySQL 网络 zlib 设置只影响传输。容量与写入失败见 [V02 至 V04](RFC.md#capacity)。

<a id="statement-cache"></a>

### 语句与缓存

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

Buffer 和行事件直接复用只读 RowsQuery。同一条语句的行共用一个来源对象，两个文本相同的语句仍是独立对象。内存估算按语句计一次原文，块目标按行开销和新增来源估算，续块不重复计费。只保存命中行需要的来源。块内 SQL 按序编号，跨块只允许延续上一块末行的来源。XA v7 按序读取时只保留最后一个来源，逐块校验，恢复至文件时沿用原始块。匿名文件额外保存可直接定位来源的偏移，支持冷启动倒序及下标访问，避免全事务字典和逐块回溯。事件集合持有文件，用户保留集合时不提前关闭。SQLite 断点格式为 v12，开发期不迁移旧 XA 载荷。

<a id="block-reuse"></a>

### 事件块历史结构复用

[验收 S405 至 S409](RFC.md#session-cases)。XA 单分支恢复和匿名文件读取共用解码侧的局部缓存，最多保存 8 个结构。块内仍按编号复用。跨块先按编号查找，再严格比较有序列和完整元数据，完全相同才复用不可变 Table。编号复用、同名结构变化及淘汰均允许重建。各次读取不向全局或下一事务发布缓存。保留原有校验、SQL 来源引用、按事件估算和溢出路径，不能用编码长度当作 PHP 内存硬限制。

列级和表级 CHECK 共用约束前缀识别和 CHECK 尾部消费，历史仓库不保存约束表达式。布尔常量按未引用关键字识别，不能保真规范化时通过已有原文标记往返快照。继续先解析再裁剪订阅范围。

### 事件集合的按块读取

[EventFile](src/Buffer/EventFile.php) 复用首尾长度定位块。下标读取记录最近解码块的首下标、起止字节位置和事件列表。命中时直接取值，未命中按目标下标到文件头、尾及缓存相邻边界的事件数选择方向。逐块核验长度和载荷，成功后替换缓存。每个迭代器保留自己的字节位置，顺序读、逆向读和 XA 原块校验不移动下标游标。只有下标读取增加一块常驻开销，不承诺随机访问为常数时间。匿名文件随最后引用释放。

### 资源和配置

事务组装器在业务事件入列前计数。组头通过 TransactionBoundary 校验后，TransactionAssembler 按声明末尾或已读的组头末尾检查字节上限。其余物理事件在行解码或载荷展开前按组起点与事件末尾检查。控制包、心跳与文件头不单独建组。两阶段 XA 分开检查，准备段额外保存起始位置，启用限制时先查短头及起止位置，再逐块读取。异常离开订阅或跳转，沿用不补写、不重连规则。单包接收、解码膨胀、序列化副本仍可能占用较大内存。

TransactionLimits 在载荷头读完后检查声明展开量，在每个非空解压块进入前瞻缓存前检查实际累计量。未压缩的原样载荷沿用相同规则。计数在每个载荷内独立，单事件大小在内部事件头读齐时校验。进入解压前仍优先检查物理事务限制。配置通过已有值对象冻结。Binlog 下的 Transaction 负责事务、语句及 XA 状态，Payload 负责帧和内部事件流，Gtid 负责标识、集合与物理定位。

<a id="sql-design"></a>

## 13. 逆向事件与 SQL 生成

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

### 事务只负责一笔内的逆向转换

`getEvents()` 和 `toBackEvents()` 返回只读 `EventCollection`。逆向块内也按倒序处理，完整构造后返回，不能部分交付，不合并同一主键的多次变化。原下标 i 在结果中的下标为 `n - 1 - i`，n 为原事件数。

构造新事件时沿用 `Event::dml()` 的字段约定。库名、表名、时间戳与历史 Table 来自原事件，来源 SQL 传 null。沿用已有不可变结构，镜像数组按值传递，不就地修改原事件，不查询当前 SchemaRepository。无需给 Event 添加正向或反向标记。

| 原类型 | 转换规则 | 必要信息 |
|---|---|---|
| INSERT | 创建 DELETE，before 取原 after，after 为 null | 保留已记录的列，定位能力交给下游判断 |
| DELETE | 创建 INSERT，before 为 null，after 取原 before | 所有可写列都有原值，含自增及不可见普通列，不要求生成列 |
| UPDATE | 创建 UPDATE，交换 before 与 after | 两侧已记录的列名集合相同，允许两侧同时缺少某列 |
| DDL | 终止整笔逆向 | 结构变化无法还原被删除的行或列值 |

**部分 UPDATE 先比较列名集合。** `getChangedColumns()` 会把仅在 after 的列视为变更。若原 before 只有 id，after 包含 id 和 note，直接交换会让 note 从变更集合消失。反过来，原 before 独有的 id 会在交换后被误当成要修改的列。因此要求两侧列集合相同，比较键的存在性，SQL NULL 计为已知值。通过后复用原有的变更列和镜像完整性判断。参见 [S53](RFC.md#sql-cases)。

跨事务排序由调用方完成。若事务 T1、T2 依次交付，分别含 A、B 和 C、D，恢复时先取 T2 的 D⁻¹、C⁻¹，再取 T1 的 B⁻¹、A⁻¹。应用保留最终结束段的交付顺序和事务边界。XA 采用终态交付顺序，不能按 PREPARE 到达顺序或 GTID 数值排序。是否处理回滚事务由应用根据状态及历史引擎决定。

### 单个事件生成一个 Sql

对齐 easyswoole/mysqli 的 `CompiledQuery` 字段命名。其 `toDebugSql()` 面向调试，CDC 的纯文本要通过独立执行验证。单独定义 `EasySwoole\MysqlCdc\Sql`，不继承驱动的查询构建器，不要求修改 mysqli。

| 公开成员 | 含义 |
|---|---|
| `public readonly EventType $type` | 输出语句类型，用于区分可执行 DML 和仅保留原文的 DDL |
| `public readonly string $sql` | DML 预处理模板或 DDL 原文 |
| `public readonly array $parameters` | 从零开始的有序标量列表，可直接交给 `Statement::execute()` |
| `toPlainText(): string` | 使用相同的编码结果生成完整 DML，DDL 原样返回 |

`Event::toSql(?array $locator = null): Sql` 是唯一的 SQL 生成入口。不引入切换返回类型的参数、隐式字符串转换或自动执行方法。预处理走 `Client::prepare($sql->sql)` 和 `$stmt->execute($sql->parameters)`，语句由调用方关闭。文本走 `Client::rawQuery($sql->toPlainText())`。`Client::query()` 接收驱动的 QueryBuilder，不把 CDC 对象传进去。

| 职责 | 输入与结果 |
|---|---|
| SqlBuilder | 读取一个 Event 的实际类型、历史库表名、列和镜像，组装一条 DML，或保留 DDL 原文 |
| TablePlan | 按 Table 复用可写列、自动更新时间列和可定位的主键。首次 INSERT 延迟生成转义列名串，随 WeakMap 键释放。LIKE 和改名可共享 Table，目标名始终来自当前事件，值表达式、参数和偏移由当前镜像决定。仅为当前调用解析显式列名并核对 before |
| ValueEncoder | 按历史 Column 和已解码值产生 SQL 表达式及其绑定值。SET、VALUES 和 WHERE 共用相同规则 |
| Sql | 保留模板、参数和生成时已知的参数位置，负责按需输出纯文本 |

**SQL 生成只看当前事件。** INSERT 按 `Table::columns()` 顺序从 after 取全部可写列。与 DELETE 逆向检查共用可写列定义，排除 `isVirtual()` 和 `isStored()`，用 `array_key_exists` 区分缺列与 NULL。DELETE 仅取 before 中的定位列。

浮点正零和负零按符号区分。UPDATE 读取当前事件的 `getChangedColumns()`，移除生成列，按历史列序从 after 取值写入 SET。没有可写变化则拒绝生成。对 `attributes->onUpdate` 标识的时间列，已变化或仅在 after 出现时显式赋值，两侧都有且相等时自赋值，缺少 after 值时拒绝生成。自赋值不占参数，避免执行时自动写入当前时间。参见 [MySQL 自动更新时间列](https://dev.mysql.com/doc/refman/8.4/en/timestamp-initialization.html)。

**定位始终读取当前 before。** 例如 id 从 100 改为 200，逆向事件的 before.id 为 200、after.id 为 100，因此相同的生成逻辑会写回 100 并定位 200。`locator=null` 时只接受完整、非空、可写的真实主键，任一成员有前缀或值缺失就不能自动定位。显式传入有序历史列名时按该列表替代主键，字段名引用与参数编码均走现有列定义。调用方保证该组合在目标端按相同语义唯一。空列表、未知或不可写列、before 缺值或 NULL 一律报 `NO_LOCATOR`。不能保真编码、将 JSON 或空间列用于定位时，报 `UNSUPPORTED_VALUE`。不回退到另一组列或 after。SET 参数始终先于 WHERE，见 [S52、S53](RFC.md#sql-cases)。

INSERT 和 DDL 无定位条件。逆向 INSERT 得到 DELETE 后，由调用者在逆向事件上重新指定定位列。`Transaction::toBackEvents()`、Config、文件和 SQLite 都不携带调用者的选择。

```mermaid
flowchart TD
    A[当前 UPDATE 或 DELETE] --> B{本次指定定位列}
    B -->|否| C[按历史主键顺序取完整列]
    B -->|是| D[按传入顺序解析历史列名]
    C --> E{可写列非空且 before 值齐全非 NULL}
    D --> E
    E -->|否| F[NO_LOCATOR]
    E -->|是| G[按历史类型和排序规则生成等值条件]
```

### 让预处理与纯文本保持一致

MySQL 的[参数标记](https://dev.mysql.com/doc/refman/8.4/en/prepare.html)只能放在数据值的位置。库、表、列逐段加反引号，内部反引号加倍。字符集与排序规则名取自历史列定义并校验标识符，文本定位条件显式追加该列的 COLLATE，避免转换表达式的默认排序规则影响比较。字符集名从支持的历史字符集中选择，精度、标度从结构化列定义取得。DML 中没有来自原始查询的 SQL 片段。

构建时区分固定片段和参数。每写入一个参数，就记下它在模板中的字节位置，并顺序追加绑定值。`toPlainText()` 依次复制固定片段和该位置对应的字面量。无需重新扫描 SQL、正则替换问号或调用连接转义函数。即使列名含 `?` 也不会错位。纯文本按需生成，不在每个事件里同时缓存两份完整语句。

| 值 | 模板及绑定 | 纯文本与条件 |
|---|---|---|
| SQL NULL | `?`，PHP null | `NULL`，优先于所有类型分支 |
| PHP 范围内的整数、YEAR | `?`，int | 十进制整数 |
| 以字符串绑定的 BIGINT UNSIGNED、BIT | `CAST(CAST(? AS DECIMAL(20,0)) AS UNSIGNED)`，无符号十进制字符串 | 例如 `CAST(CAST('18446744073709551615' AS DECIMAL(20,0)) AS UNSIGNED)` |
| DECIMAL | `CAST(? AS DECIMAL(p,s))`，保留标度的十进制字符串 | p、s 为历史精度与标度，示例见 S52 |
| FLOAT、DOUBLE | `?`，有限 PHP float | 使用可往返、与区域和 PHP 精度配置无关的数字格式，带指数以表达浮点类型 |
| DATE、TIME、DATETIME、TIMESTAMP | `?`，解码后的日期时间字符串 | 单引号包裹，保留符号和小数秒，TIMESTAMP 使用 UTC |
| BINARY、VARBINARY、BLOB | `UNHEX(?)`，大写十六进制字符串 | `UNHEX('00FF')`，空字节串写作 `UNHEX('')` |
| CHAR、VARCHAR、TEXT | `CONVERT(UNHEX(?) USING cs)`，原列字节的十六进制 | cs 为历史列字符集，保留 latin1 等非 UTF-8 字节 |
| JSON | `CAST(CONVERT(UNHEX(?) USING utf8mb4) AS JSON)`，JSON 文本的十六进制 | 以解码后的 JSON 逻辑值为准，不承诺恢复内部二进制布局及原生扩展类型 |
| ENUM、SET | 序号或掩码绑定为十进制字符串。ENUM 和至多 63 个成员的 SET 用 `CAST(? AS UNSIGNED)`，64 个成员的 SET 用上述 BIGINT 的双层转换 | 非 NULL 成员只用对应镜像的日志原值，缺失即报 UNSUPPORTED_VALUE。宽 SET 的列侧条件见[定位表达式](#key-parts) |
| 空间列 | `UNHEX(?)`，与二进制列共享编码，绑定完整的 4 字节 SRID 前缀和 WKB 十六进制 | 仅写值，禁止定位。由目标 MySQL 约束类型和 SRID，不拆头或重新解释坐标轴 |

字符串参数只包含约定格式的数字、日期时间或十六进制字符。任意业务字节均先转十六进制，避免连接字符集或反斜线模式改变含义。对象中的参数是**实际绑定值**，例如二进制 `00FF` 对应四个 ASCII 字符 `'00FF'`。编码规则参考 MySQL 的[类型转换](https://dev.mysql.com/doc/refman/8.4/en/cast-functions.html)、[UNHEX](https://dev.mysql.com/doc/refman/8.4/en/string-functions.html)、[ENUM](https://dev.mysql.com/doc/refman/8.4/en/enum.html)、[SET](https://dev.mysql.com/doc/refman/8.4/en/set.html) 和 [空间数据存储格式](https://dev.mysql.com/doc/refman/8.4/en/gis-data-formats.html)。

### 失败范围和执行条件

| 调用与异常 | 原因 | 结果 |
|---|---|---|
| `toBackEvents()` 抛 `EventReversalException` | `IRREVERSIBLE_DDL` | 纯 DDL 或混合事务含 DDL，整笔不可逆 |
| 同上 | `INCOMPLETE_IMAGE` | DELETE 缺少可写列，或 UPDATE 两侧列集合不同，整笔不可逆 |
| `toSql()` 抛 `SqlGenerationException` | `NO_LOCATOR` | 当前 UPDATE 或 DELETE 缺少可用主键或本次指定的定位列不可用 |
| 同上 | `MISSING_VALUE` | 当前 INSERT 缺可写列，或 UPDATE 缺必要的目标值 |
| 同上 | `NO_WRITABLE_CHANGE` | 当前 UPDATE 没有可重建的可写变化 |
| 同上 | `UNSUPPORTED_VALUE` | 类型、字符集、成员或空间值超出编码范围 |

逆向异常保留原事件从零开始的下标。SQL 异常只描述当前事件，列表中的位置由遍历方掌握。两者均给出原因、库表及相关列，不附行值、参数或完整 SQL。异常若离开业务回调，会向调用方传播，订阅退出且不补写进度。下次订阅可重放未确认组。

**整笔逆向成功仅保证事件列表完整。** 例如没有主键的 INSERT 可逆向为 DELETE，其他下游仍可读取镜像。生成该 DELETE 的 SQL 时才会报 `NO_LOCATOR`。逐条转换失败不会撤销调用方已经执行的语句。应用若要在执行前发现整笔的 SQL 生成错误，可先收集全部 `Sql` 再写入。目标库执行阶段的事务、失败回滚和幂等仍由应用控制。

逆向集合可以单独转入文件。只有逐条调用 `toSql()` 才分配相应模板和参数。收集整笔 SQL 会增加内存消耗，十六进制参数的字符数是源字节数的两倍。

执行两种 DML 都假设目标结构及起始行状态匹配、连接使用 utf8mb4、`time_zone='+00:00'`、SQL_MODE 接受相应值。显式恢复自增列的 0 需要 `NO_AUTO_VALUE_ON_ZERO`。组件不修改会话、不切换库名、不自动处理冲突。参见 [MySQL 时间类型](https://dev.mysql.com/doc/refman/8.4/en/datetime.html) 和 [SQL 模式](https://dev.mysql.com/doc/refman/8.4/en/sql-mode.html)。

DDL 原文可能依赖源会话的默认库和解析模式。事件上的订阅库名不足以重建全部上下文，且许多 DDL 会[隐式提交](https://dev.mysql.com/doc/refman/8.4/en/implicit-commit.html)。因此保留原文供审阅，不解析其中的问号，也不通过改写 DDL 生成逆操作。回滚状态、XA 终态与回调确认继续遵循[事务结果与 XA](#transaction-status)，不新增 SQL 生成专用的订阅分支。

<a id="key-parts"></a>

### SQL 定位精度与主键成员

**定位表达式**　TablePlan 按[本次调用](RFC.md#locator)确定定位列。SqlBuilder 单独生成每列的等值条件，ValueEncoder 继续按 before 和 after 的原始掩码编码参数。SET 最多 53 个成员时最大掩码为 2⁵³−1，保留列侧直接比较。54 至 64 个成员在等式两侧显式转换为 UNSIGNED，避免隐式比较发生舍入或漏匹配。列侧 CAST 可能增加扫描成本。不能用 LIMIT 或附加一次不精确比较来补救。64 成员 SET 以及 BIT、BIGINT 以字符串绑定的无符号大数先显式转为 DECIMAL(20,0)，再转 UNSIGNED，防止预处理在转换前按有符号范围截断。ENUM 与其他整数保持原规则。

SET 空集合按原始掩码 0 编码，ENUM 错误编号 0 拒绝回放。先判定实际可写变化，再处理时间列自赋值。定位字符集和 COLLATE 必须来自同一历史列。

<a id="runtime-design"></a>

## 14. 运行状态与订阅指标

[公开约定](RFC.md#runtime) · [验收 S131 至 S144](RFC.md#runtime-cases) · [事务时间与指标](#metrics-design)

运行状态仅在当前订阅中维护。读取时构造独立的只读快照，进度直接取自 CheckpointTracker，不复制表、行事件或事务。断线时舍弃未持久化批次，只保留最近已知的落盘位置。外部 stop 优先显示 STOPPING。心跳、物理事件和完整事务分别记录本地接收或处理时间，不把空闲时长当作复制延迟。

```mermaid
flowchart TD
    A["IDLE"] -->|订阅开始| C["INITIALIZING"]
    C -->|执行 connect| B["CONNECTING"]
    B -->|调用结束| C
    C -->|连续流就绪| D["SUBSCRIBING"]
    D --> E["PROCESSING"]
    E -->|处理成功| D
    C -->|已识别断线| R["RECONNECTING"]
    D -->|已识别断线| R
    R -->|开始下一次尝试| C
    R -->|放弃| A
    R -->|请求停止| S["STOPPING"]
    D -->|请求停止| S
    E -->|请求停止| S
    C -->|请求停止| S
    S -->|退出| A
```

图示正常流转和重试。停止请求会覆盖当前显示状态，异常退出也会释放订阅并回到 IDLE。故障归因的 CONNECT、INITIALIZE、SUBSCRIBE 与这些运行状态分开判断。

- `cdc_checkpoint.last_gtid` 随位置、时间原子更新，记录最后完整组的 GTID 或 null。跳转工作库跳过普通事务更新时保留内存中的最后标识，验证通过后随目标前边界统一发布。同源从文件位置恢复，换源按完整集合 D 接续。last_gtid 不能代替 D。

<a id="metrics-design"></a>

### 事务时间和订阅指标

[公开契约](RFC.md#metrics) · [验收 S227 至 S235](RFC.md#metrics-cases)

#### 组头与组尾

普通与匿名 GTID 的逻辑时钟之后是可选的 7 字节小端时间，最高位表示另有 7 字节原始时间。解析时去掉标志，事务长度字段从实际时间段之后读取。带标签格式按字段 6、7、8 读取当前节点时间、可选原始时间和长度。省略原始时间表示与当前节点相同。编码依据见 MySQL 的[普通组头](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/control_events.cpp)与[带标签字段定义](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/control_events.h)。

TransactionAssembler 在组头暂存时钟和时间，组尾交出元数据后清空。Transaction 以物理跨度计算字节。XA 恢复只补入历史事件和准备 GTID，继续使用终态元数据。时间字段不写入 XA 事件块。

#### 统计边界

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

SubscriptionRetry 在复制流入口按原始长度计量，换源交还已读事件时不二次计量。物理计量与重连失败次数的重置规则相互独立。业务回调正常返回后，SubscriptionMonitor::delivered() 按集合数量减 DDL 数量取得交付行数。CheckpointTracker 在统一写入路径测量 advance，覆盖轮转、合并、尾部刷新和 XA 等即时确认。耗时用单调时钟，只有成功返回才发布。回调耗时不包含 XA 恢复和 SQLite 写入。

SubscriptionMonitor 在 record 成功后用同一次本地墙钟采样更新最后处理时间和延迟。延迟比较原始提交与本地完成，包含上游复制和当前处理所花时间。零值、无时间字段、首笔尚未完成时保持未知。处理时间和源时间分别保留秒单位以兼容既有语义。状态采样不触发查询、刷新或额外定时器，监控只保存指标、[源信息](#source-state)和当前进度跟踪器。每次显式订阅新建监控，断线释放跟踪器，保留最近成功采样及累计工作量。指标不参与断点恢复或重试决策。

<a id="extension"></a>

## 15. 扩展与部署边界

### 并发边界

**一个 MysqlCdc 对应一个库。** 多库由调用者分别创建配置和实例，使用不同 serverId 与 sqlitePath。每个实例独立拉流、加锁、维护结构与 XA、重连及确认。允许共用 tempDir。代价是重复传输日志，跨库事务分别交付，无跨实例顺序或原子确认。

[MysqlCdc](src/MysqlCdc.php) 在可能切换协程前标记实例占用。[SubscriptionLock](src/Storage/SubscriptionLock.php) 在规范化后的 SQLite 路径旁打开 `.lock` 文件，以非阻塞排他锁协调不同实例和本机进程。锁覆盖启动、消费、业务回调和确认。锁竞争抛出 `SubscriptionLockedException`。

- 生成器从开始迭代到结束或释放期间持锁。进程退出且文件句柄全部关闭后可重新取得锁。残留的锁文件可以复用，运行中不能删除。
- `getCheckpointPosition()`、`getCheckpoint()` 和 `getPendingXaTransactions()` 可只读查询已落盘状态。分别调用时可能跨过一次提交。
- 每个复制客户端使用独立的非零 `serverId`，且不能等于源端 ID。不同订阅用不同路径。该锁仅协调共享本地锁文件的消费者，不提供跨主机选主。

调用方在回调返回前完成可靠交付。SQLite 只合并已处理的进度，DDL、XA、轮转及正常停止均可提前刷新。下游已成功但本地尚未持久化时可能重放，去重由调用方处理。没有下游批量回调、单独 ACK 或 onBeforeFlush。

### 物理位置和部署边界

[验收 S355 至 S358](RFC.md#final-boundaries) 共用 BinlogPosition 的文件偏移范围 4 至 0xffffffff。Checkpoint、显式文件目标和文件复制请求沿用该范围，避免无符号 32 位打包截断。源端文件大小是扫描上界，可以大于最大偏移。GTID 集合命令继续由服务器选择起点。

- GroupLength 在已知组长时用最大偏移减起点与组长比较，先检查再相加。只按外层物理事件计算，压缩载荷内部事件不另计跨度。
- 没有声明长度时，BinlogHistory 沿用实际事件起点与上一物理位置的连续性校验。回绕不得进入回调和确认。心跳、模拟轮转和补发格式描述沿用各自规则，真实轮转后从新文件头开始验证。
- 文件越界不会触发自动跳过、重置或换源。进程隔离、本机 SQLite 存储和初始化重试由部署方安排，组件不引入任务调度。见 [RFC 设计边界](RFC.md#open)。

### 修改时如何定位验证范围

| 变动 | 复用的位置 | 至少检查 |
|---|---|---|
| 新物理事件或载荷 | 物理解码、扫描模式和完整流边界 | 采集、只读、订阅和跳转对同一输入的处置，位置和物理字节只计一次 |
| 新 DDL 或列类型 | 语句分类、结构演进、历史列定义 | 初始字典与增量结果一致，重开断点、跨 XA 和 SQL 输出保真 |
| 确认或恢复规则 | 跟踪器冻结边界，存储层原子提交 | 回调前后、提交前后分别中断，检查 C、D、S、X 及重复交付范围 |
| 运行指标 | 复用已有处理时点 | 只采样，不触发源端查询、持久化或重试 |

兼容性套件通过现有公开 API 和独立写入连接检验真实日志。用标记事务界定停止位置，回调返回后重开 SQLite 核对结构。不在运行时识别工具、不改写工具 SQL、不新增测试专用业务接口。
