# MySQL CDC 设计说明

**开发草案**　[验收场景和待决问题](RFC.md) · [入口](src/MysqlCdc.php) · [配置](src/Config.php) · [断点合并](#checkpoint-tracker) · [重连](#reconnect) · [阶段一](#phase1) · [阶段二](#sql-design) · [阶段三](#phase3)

> 本文描述当前工作区的实现。三个阶段的验收范围与实际覆盖见 [RFC 本轮验证](RFC.md#architecture-results)。

一次订阅对应一个源实例、一个数据库和一个本地 SQLite 文件。目标是在停机期间发生多次改表、日志轮转或 XA 分支交错时，仍按每笔事务发生时的字段含义交付数据。

**恢复的基本要求**是从上一次本地提交继续时，能解释下一条日志，也能完成所有已经读过但尚未结束的 XA 分支。为此，位点、有序表结构和待决 XA 必须一起恢复。

调用契约见 [RFC 第 1 节](RFC.md#scope)。公开入口负责参数类型、协议范围和订阅互斥。组件不推测调用意图，不为错误顺序补做操作，也不为内部类的任意组合维护兼容行为。数据完整性检查覆盖实际的源端事件和本地恢复状态。

### 三阶段设计总览

| 阶段 | 变化落点 | 保持不变 |
|---|---|---|
| [一　启动与恢复](#phase1) | Bootstrap 采集结构，SubscriptionSession 处理缺失 XA，订阅层检查级联外键 | 正常回调语义、完整的准备段、位点与历史摘要约束 |
| [二　事件输出](#sql-design) | Transaction 按需逆向，Event 生成 SQL 并提供 [DDL 操作](#ddl-operations) | 交付顺序、事务状态和确认协议 |
| [三　GTID 定位](#phase3) | 管理入口选择历史演进或重新采集，验证成功后发布完整恢复状态 | 正常订阅仍以文件和位置续读，不在回调内跳转 |

恢复状态由下一读取位置及其历史摘要、该位置的结构、仍在等待终态的 XA 三部分组成。`Checkpoint` 对象描述前两部分，待决记录由同一个 SQLite 文件保存。仅复制 `Checkpoint` 对象无法恢复跨起点的准备段。所有阶段沿用现有订阅锁及 SQLite 事务，不引入常驻辅助连接。完整的操作矩阵见 [RFC 三阶段实现](RFC.md#roadmap)。

## 1. 从复制流到业务回调

```mermaid
flowchart TD
    A["MysqlCdc 持有订阅锁"] --> B["Bootstrap 建立或恢复断点"]
    B --> C["ReplicationConnection 校验文件历史并续读"]
    C --> D["EventDecoder 解码物理事件"]
    D --> P["BinlogHistory 验证位置与轮转"]
    P --> E{"读取入口"}
    E -->|events| F["实例级 Binlog Event"]
    E -->|rows 或 subscribe| G["SchemaDecoder 应用 DDL 并映射行"]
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
| `events()` | 实例级原始事件，含其他库、控制事件及校验码 | 可建立起点，迭代不确认进度 |
| `rows()` | 订阅库的具名行，可能来自最终回滚的事务 | 同上，DDL 仅在本次迭代内演进 |
| `subscribe($callback)` | 按结束段顺序交付的 `Transaction`，内含有序业务 `Event` | 普通事务按策略刷新，DDL、XA 和已验证的轮转立即确认 |

[协议适配层](src/Protocol/ReplicationConnection.php) 复用 mysqli 的连接、认证、TLS、网络压缩和报文读取。CDC 自己负责复制命令、校验码、事件解析、事务和恢复。采集连接只在启动阶段使用，日常应用 DDL 无需额外的 MySQL 连接。

四个启动入口共享 AUTO 和 RESUME。重置只通过独立的管理方法执行。`stop()` 仅向当前 `subscribe()` 会话发出停止请求。原始事件和具名行由调用方结束迭代并释放生成器。各入口的起点和副作用见 [RFC 启动与清空](RFC.md#startup)。

### 模块职责

| 模块 | 职责和状态 |
|---|---|
| MysqlCdc | 管理锁、会话和公开入口 |
| Bootstrap、SchemaSnapshotReader | 前者选择采集或恢复，校验源端与窗口。后者使用采集连接读取字典和索引 |
| ReplicationConnection、EventDecoder | 前者管理复制报文，后者按文件校验并解码物理事件 |
| BinlogHistory | 维护文件、已读位置、轮转证据和摘要，向三个入口提供连续事件 |
| QueryClassifier、DdlParser | 分类器识别控制、XA、运维和对象类别。解析器只处理结构语法 |
| SubscriptionSchema、SchemaRepository | 前者判断订阅范围和原语句归属。后者原子演进表结构并返回有序变化 |
| SchemaDecoder | 按源版本和语句维护表映射，解码具名行 |
| TransactionAssembler | 按事务阶段组装有序事件，同时记录 DDL 引用 |
| SubscriptionSession | 管理本轮停止请求、交付与缺失 XA 决策 |
| SubscriptionRetry | 仅登记源端传输错误，维护连续失败次数及下一轮启动模式 |
| CheckpointTracker | 管理处理进度、已落盘位置、确认批次与刷新时机 |
| CheckpointStore、XaStore | 前者提交本地事务，后者使用同一连接保存和恢复待决分支 |

Schema 不依赖复制连接、SQLite 或业务回调。存储层消费结构变更结果，不重新解析 SQL。同一份状态由一个模块维护，读取位置由历史跟踪持有，处理完成和已落盘的位置由断点跟踪器持有。

### 并发边界

**一个 MysqlCdc 对应一个库。** 多库由调用者分别创建配置和实例，使用不同 serverId 与 sqlitePath。每个实例独立拉流、加锁、维护结构与 XA、重连及确认。允许共用 tempDir。代价是重复传输日志，跨库事务分别交付，无跨实例顺序或原子确认。

[MysqlCdc](src/MysqlCdc.php) 在可能切换协程前标记实例占用。[SubscriptionLock](src/Storage/SubscriptionLock.php) 在规范化后的 SQLite 路径旁打开 `.lock` 文件，以非阻塞排他锁协调不同实例和本机进程。锁覆盖启动、消费、业务回调和确认。锁竞争抛出 `SubscriptionLockedException`。

- 生成器从开始迭代到结束或释放期间持锁。进程退出且文件句柄全部关闭后可重新取得锁。残留的锁文件可以复用，运行中不能删除。
- `getCheckpoint()` 和 `getPendingXaTransactions()` 可只读查询已落盘状态。分别调用时可能跨过一次提交。
- 每个复制客户端使用独立的非零 `serverId`，且不能等于源端 ID。不同订阅用不同路径。该锁仅协调共享本地锁文件的消费者，不提供跨主机选主。

## 2. 启动和恢复

```mermaid
flowchart TD
    A{"入口"} -->|reset| B["采集前取得 P0"]
    A -->|clear| L["本地事务移除 CDC 表后返回"]
    A -->|初始化或消费| C{"本地断点"}
    C -->|无且 AUTO| B
    C -->|无且 RESUME| N["NOT_FOUND"]
    C -->|损坏或版本不兼容| X["停止，保留本地状态"]
    C -->|当前格式且结构有效| D["核对源、库名、大小写模式<br/>文件及位置"]
    B --> E["按配置检查级联外键<br/>读取元数据后取得 P1"]
    E --> F{"同一文件且位点未回退？"}
    F -->|否| X
    F -->|是| Q{"首次流式 AUTO 且 P0 = P1？"}
    Q -->|是| R["正式连接校验至 P0，保留原流"]
    Q -->|否| T["临时连接校验至 P1<br/>窗口内仅允许安全事件，摘要止于 P0"]
    R --> G["原子保存 P0、历史摘要及初始结构"]
    T --> G
    R -->|失败| X
    T -->|失败| X
    D -->|不一致| X
    D -->|一致| H{"断点文件前缀与摘要一致？"}
    H -->|否| X
    H -->|是| I["复用已校验的历史结构"]
    G -->|采集或写入失败| X
    G -->|成功| J["返回起点或进入复制流"]
    I --> J
```

### 一次启动只解析一次快照

[CheckpointStore](src/Storage/CheckpointStore.php) 读取或准备发布断点时构建 [SchemaRepository](src/Schema/SchemaRepository.php)。[启动快照](src/StartupSnapshot.php)把位点与这份已验证的结构一起传递给解码器。每次重放独立复制库表映射，复用不可变的表和列对象。失败重试不会沿用上一次尚未确认的 DDL。对外仍返回只读的 `Checkpoint`。独立查询与下一次订阅各自读取当时的已提交状态，不在会话间缓存结构。

### 为什么保存 P0

[Bootstrap](src/Bootstrap.php) 在读表结构前后各采样一次。采集连接克隆调用方配置，固定使用 utf8mb4，并设置会话引号和转义规则。由 [SchemaSnapshotReader](src/SchemaSnapshotReader.php) 在主连接读取字典，并在同一采集窗口内用 `SHOW CREATE TABLE` 取得列序、类型、字符集、生成列、索引顺序、引擎与库表排序规则。

若 P0 至 P1 只有可识别的普通 ROW 事务，窗口内表结构未改变。保存 P0 可以交付采集期间的写入。保存 P1 会漏掉这些写入。[BinlogHistory](src/Binlog/BinlogHistory.php) 对整个实例的窗口做保守判断，遇到 DDL、XA、未知事件、跨文件或回退就停止此次采集。失败后需重新尝试。

首次采集、`reset()` 和 `syncSchema()` 按 `setCheckCascadingForeignKeys(true)` 检查目标库已有的 CASCADE、SET NULL 外键。该开关默认关闭，开启后也检查运行中新增的约束。组件不合成源端没有记录的级联行。启动时不查询实例的待决 XA，独立结束段按[缺失决策](#phase1)处理。

Group Replication 的采集窗口尚未专项验证。运行时能识别某类事件，不代表它足以证明采集前后结构一致。当前窗口遇到 `TRANSACTION_CONTEXT`、`VIEW_CHANGE` 或 `IGNORABLE` 会停止采集。先保留原断点，后续按 [V06](RFC.md#capacity) 取得实际事件序列再决定放行范围。

### 为什么恢复要重读文件头

同一源可能重置日志并复用文件名和字节位置。仅校验 UUID、文件名和长度，可能把旧列序套在另一段历史上。当前做法如下。

1. 先查日志清单和大小。缺文件报 `BINLOG_PURGED`，超出范围报 `INVALID_POSITION`。恢复时允许目标库已经被删除，以便按序处理后续 DROP 和重建。
2. 从该文件位置 4 起检查事件长度、边界和适用的 CRC32。格式描述中的文件使用标记会随关闭变化，计算摘要时清除此位。模拟轮转和心跳不参与摘要。
3. 按事件计算 `SHA256(上一次摘要的十六进制文本 || 当前事件字节)`，首项的前值为空串。文件起点 4 特殊处理，以格式描述为锚。轮转发布时使用已确认的文件头结束位置。摘要不符报 `HISTORY_MISMATCH`。
4. 独立 `initialize(RESUME)` 用临时复制连接校验。流式恢复在实际复制连接上先校验再续读，输出初始模拟轮转和格式描述，跳过已确认的业务事件。首次采集仅在需要另开正式复制连接时重新校验起点。

**成本与边界**　校验开销随当前文件已读字节数增长，历史行无需重新映射。只校验当前文件已读部分。若日志重建后这部分字节完全相同，尤其仅有文件头时，摘要无法区分两次历史。源端未写入日志的 DDL 也无法据此发现。

### 断点校验与心跳

将本地记录有效性和远端日志连续性分两步判断。对持久化的 v7 断点，`history_digest` 必须是 64 个小写十六进制字符。`getCheckpoint()` 及恢复加载先检查格式，缺失或非法报 `INVALID_SCHEMA`。格式正确但源端计算结果不同才报 `HISTORY_MISMATCH`。禁止从当前源端补造旧摘要。

[ReplicationConnection](src/Protocol/ReplicationConnection.php) 使用复制心跳。请求间隔为 `min(timeout / 2, 上限)` 秒，`subscribe()` 逐笔确认时上限 1 秒，业务合并时取刷新间隔并限制在 0.1 到 1 秒之间，`events()` 和 `rows()` 上限 30 秒。以默认 15 秒读超时为例，分别请求 1 秒和 7.5 秒。调度和网络延迟会影响实际到达时间。订阅的网络读取超时可交给[重连决策](#reconnect)，默认仍向上传播。

- 追平日志后，心跳可唤醒停止检查和已处理事务的到期刷新。没有待刷新的事务时不写 SQLite。心跳自身不触发业务回调，也不能结束事务。
- 历史扫描与实时跟踪统一排除 `HEARTBEAT`、`HEARTBEAT_V2`。在检查物理事件位置之前识别心跳，同步排除在复制层的扫描进度计算之外。不能把心跳报告的位置当作已验证字节，也不能让心跳掩盖真实事件断档。
- 只在验证固定历史前缀时记录最后一次物理进展时间。连续收到心跳却没有读到目标位置时，在心跳到达时检查距上一次物理进展的时间。达到配置的读取超时后抛出 `RuntimeException`，报告目标位置和最后的物理位置，保留断点。总扫描耗时可以超过一次读取超时。追平后的正常空闲订阅不适用此上限。

心跳到达时才检查无进展时长。若心跳间隔稳定为 H，检测通常发生在 `timeout` 到 `timeout + H` 之间，网络延迟和协程调度可能继续推迟检测。无报文到达时走单次读取超时。两种超时均不推进断点，具体时序见 [S30](RFC.md#heartbeat-cases)。

首次流式 AUTO 在 P0 = P1 时用正式 serverId 和该入口的心跳周期校验前缀，先原子保存初始断点，再从同一生成器输出模拟轮转、格式描述和后续物理事件。即使 P1 之后立即有写入，也不能多调用一次 next()。写入失败、提前释放和异常退出均由会话关闭连接。P0 < P1 时保留临时窗口校验和正式连接重读两步，不缓存窗口事务，不从 P1 跳读。独立初始化和重置不保留连接。见 [V01](RFC.md#capacity)。

字典按库批量读取列和索引。对有索引的表保留 SHOW CREATE TABLE，保证声明次序和显式算法可恢复。[V05 历史采样](docs/verification-history.md) 的查询次数随有索引的表数线性增加。大库的逐表查询采用[有限并发](#header-search)，详见[串行与并发采集对照](RFC.md#header-results)。

<a id="reconnect"></a>

### 订阅生命周期与重连

[公开契约](RFC.md#disconnect) · [验收场景 S121 至 S130](RFC.md#disconnect-cases)

```mermaid
flowchart TD
    A["锁定订阅并固定配置"] --> B["加载本地断点"]
    B --> C["连接源端，建立或验证断点"]
    C --> D["建立新的解析状态，从已落盘位置续读"]
    D --> E{"本轮结果"}
    E -->|正常停止| F["刷新已处理进度"]
    E -->|源端传输中断| G["丢弃未确认状态并关闭连接"]
    C -->|源端传输中断| G
    G --> H{"持锁调用 onDisconnect"}
    H -->|严格 true 且未停止| B
    H -->|已请求停止| J["释放订阅锁"]
    H -->|未设置、拒绝或抛异常| I["向外抛出异常"]
    E -->|其他错误| I
    F --> J
    I --> J
```

- 一次 subscribe 占用一次实例标记和文件锁。每次尝试独立创建复制连接、SubscriptionSession、历史跟踪、结构映射、事务组装和 CheckpointTracker。断线时先关闭本轮连接及 SQLite 句柄，回调等待期间继续持锁。stop 在决策前后检查，不强行打断协程等待。没有后台重连任务。
- [SubscriptionRetry](src/SubscriptionRetry.php) 只在启动访问源库及复制流取包范围内识别传输异常。启动包装保留 BootstrapException 和 mysqli 前因。底层通用异常只识别已知传输错误和明确的服务端断连。mysqli 的 PacketStream 可能用通用异常和错误码 0 表示连接关闭，因此按驱动生成的 I/O 操作前缀识别，升级驱动时需复测。对端发送合法 EOF 时，常驻复制流抛出 `ReplicationEndedException`，有限扫描允许在目标处正常结束，未到目标即结束按历史不连续处理。未知响应直接报错。认证、证书、协议、解码、历史、存储和用户回调失败不重试。网络中断不执行尾部刷新。
- CONNECT 对应连接和握手。INITIALIZE 包括字典查询、正式复制会话建立与断点前缀核验。起始格式描述交还订阅层后进入 SUBSCRIBE。失败次数只在随后首次收到物理事件或正常心跳时清零。历史前缀、起始控制包和仅建立 TCP 都不表示恢复成功。
- 读取到已有快照时立即固定后续模式为 RESUME，首次 AUTO 发布快照后也固定为 RESUME。每轮重新读取 SQLite，保持原 serverId 和订阅源，严格校验历史。若断点丢失按 NOT_FOUND 停止。未完成首次建点时仍使用原启动模式。`events()` 和 `rows()` 不参加重连。

<a id="runtime-design"></a>

### 进度、连接阶段和资源限制

[公开约定](RFC.md#runtime) · [验收 S131 至 S144](RFC.md#runtime-cases)

**第一批。** 文件头尚未确认时，CheckpointTracker 仍在旧文件上。心跳检查冻结的旧边界是否到期，不借用新文件名或摘要。有限扫描在预期位置之前遇到 EOF 时报告目标和实际位置，不把无法确认的历史自动归为可重试故障。连接阶段由实际 connect 调用标记，单独追踪每个工作连接的异常，不能让并行握手覆盖主连接阶段。服务端连接数耗尽只在建连时重试，查询中断只在常驻续读时重试，明确的会话终止按实际阶段重试。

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

- `cdc_checkpoint.last_gtid` 随位置、时间及历史摘要原子更新，记录最后完整组的 GTID 或 null。跳转工作库跳过普通事务更新时保留内存中的最后标识，验证通过后随目标前边界统一发布。恢复仅依据原有源身份、文件、位置、摘要、结构和待决状态。开发期不迁移旧格式。
- 在事务组装器内按业务事件入列前计数。物理跨度在 SchemaDecoder 分派前由组起点和事件末尾计算，控制包、心跳与文件头不单独建组。两阶段 XA 分开检查，准备段额外保存起始位置，启用限制时先查短头及起止位置，再逐块读取。异常离开订阅或跳转，沿用不补写、不重连规则。单包接收、解码膨胀、序列化副本仍可能占用较大内存。
- 表级过滤和事务分块见[事务缓存](#buffers)。压缩仍待决。

### 实时连续性

[BinlogHistory](src/Binlog/BinlogHistory.php) 在返回原始事件或送入结构解码前验证实时事件。历史扫描和实时读取共用物理边界检查，普通事件的结束位置应等于已读位置加原始事件长度。实际 ROTATE 和 STOP 也需要验证。断档、重叠或回退时先报 `HISTORY_MISMATCH`，不能把错误事件交给字段映射、事务组装或确认逻辑。详见 [S40、S41](RFC.md#continuity)。

复制连接在前缀验证后再次输出起始模拟轮转和格式描述，供下游设置文件和版本。它们不重复计入摘要，断点为 4 时读取位置移到格式描述末尾。模拟轮转和心跳不按普通物理事件计长。格式描述的使用标志在 CRC 与历史摘要计算前采用相同的规范化规则。

### 文件轮转

轮转必须处在事务边界。真实 ROTATE 声明目标文件。源端正常重启可能只留下 STOP，再由复制连接发出模拟轮转。缺少 STOP 时，仅当启动时的日志清单证明旧文件大小等于已读位置且目标是紧邻后继，才接受该模拟跳转。

目标必须从位置 4 开始。等待格式描述及紧随其后的 PREVIOUS_GTIDS，按[文件头策略](#header-search)一次提交新文件、文件头结束位置和新摘要。保留最近确认的事务时间、表结构和待决 XA。若此前失败，仍需源端保留旧断点文件。参见 [S02、S07、S12](RFC.md#scenarios)。

<a id="phase1"></a>

### 第一阶段　启动、缺失 XA 与结构刷新

**入口。** 保持 `initialize()`、无参数 `reset()`、`clear()` 的状态语义。移除 Config 中的 `setCheckPendingXa()`、对应读取和采集连接的 `XA RECOVER`。只移除启动前对实例全部待决分支的检查，保留采集窗口内对 XA、DDL 和轮转的限制。`events()` 和 `rows()` 不承担终态决策。

**独立结束段。** `subscribe()` 的第三个参数 `onMissingXa` 专门处理找不到对应准备记录的独立结束段。`SubscriptionSession` 在恢复准备段这一步区分查无记录和载荷损坏。只处理该次读取明确返回的 `XA_NOT_FOUND`，不在整个回调或确认流程外捕获同名异常。普通订阅仍走[原交付流程](#transaction-status)。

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
    F -->|布尔 true| G["连同前序未刷新的事务<br/>仅更新位点与摘要"]
    G -->|写入失败| X
    G -->|提交成功| H["继续读取或响应停止请求"]
```

`onMissingXa` 可读取 XID、终态、结束段 GTID（匿名时为 null）、文件和位置。事件列表为空代表准备段不可得，没有证据说明订阅库零行。应用据此决定是否放弃这一段，处理回调本身也可能因确认失败而重试。它与业务回调互斥，同样持订阅锁且不持 SQLite 写事务。业务回调返回 false 仍确认，决策回调返回 false 则停止。

**确认分支。** `CheckpointStore::advance()` 当前会对独立结束段执行 `XaStore::forget()`。显式跳过须走仅更新位点的分支，复用旧位点匹配和事务结束时冻结的摘要。不能尝试删除不存在的记录，也不能忽略正常删除失败。无需占位记录、长期忽略名单或源端 XA 操作。语义见 [S61 至 S63](RFC.md#phase1-cases)。

**只刷新结构。** 新增 `syncSchema(): Checkpoint`，与 `reset()` 共用管理入口、采集连接和 `SchemaSnapshotReader`，分别处理发布。

1. 独占订阅锁，按 RESUME 要求读取并验证原断点 C、源身份、订阅库、大小写模式及 C 的历史。没有 C 则报 `NOT_FOUND`。
2. 按 P0、结构、P1 的原采集顺序读取，沿用窗口校验、字符集及可选外键检查。源端读取期间不占用本地写事务。P0、P1 仅用于采集验证，均不替代 C。
3. 用一个 SQLite 事务核对 C，替换完整表清单、列、索引及库级结构元数据，包括移除新快照中已不存在的表。保留原文件、位置、摘要、事件时间和全部待决载荷。准备段内部的历史表定义不随刷新改变。提交成功后返回新快照，失败则回滚。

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

[SubscriptionSchema](src/Binlog/SubscriptionSchema.php) 按实际对象名判定订阅范围。限定库名优先于 QUERY 默认库。确定属于外库的操作可以过滤。跨订阅边界迁表、从外库 LIKE 复制未知结构、涉及本库的非 ASCII DDL 缺少 UTF-8 写入上下文时停止。

[DdlParser](src/Schema/Parser/DdlParser.php) 负责语法，[SchemaRepository](src/Schema/SchemaRepository.php) 在执行每一步操作时记录前后定义。整条成功后一次发布新映射，并按操作顺序返回 `SchemaChange` 列表。连续改名按当时的名称取表。订阅层在过滤之前记录原语句归属，再用返回的变化和库默认排序规则构建事件。分区交换的双方校验仍由订阅层负责。[SchemaDecoder](src/Binlog/SchemaDecoder.php) 把当前表定义绑定到语句使用的 table_id。语句结束及轮转时清除映射，已演进的结构继续保留。独立 DDL 在 QUERY 结束时交付，事务内的 `CREATE TABLE ... SELECT` 等到事务结束才一起确认。

MINIMAL 缺少列名时，列数和类型相同也无法独立证明列序正确。发生 DDL 时，只有回调成功且 SQLite 提交后，新的列序才成为恢复依据。逐笔输入、列值和重试预期见 [RFC 停机改表示例](RFC.md#ddl-examples)。

[Layout](src/Binlog/Field/Layout.php) 在 FULL 提供列名、ENUM 或 SET 成员时额外核对，具名行使用历史定义中的成员。部分字符集转换需要 iconv。稀疏行按原列序号读取，缺列不占键，SQL NULL 保留键。行镜像策略见 [RFC 的支持范围](RFC.md#scope)。

<a id="query-routing"></a>

### QUERY 的分类与事务边界

[QueryClassifier](src/Binlog/QueryClassifier.php) 检查源端错误码并按版本和 SQL_MODE 分类。XA 控制命令携带规范化分支标识，与二进制准备事件共用标识编码。运维类别交给 [SubscriptionSchema](src/Binlog/SubscriptionSchema.php) 按订阅库决定是否忽略。组装器只判断事务阶段。采集窗口仅复用普通事务控制的识别，保持更严格的白名单。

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

[PartitionParser](src/Schema/Parser/PartitionParser.php) 保存分区名和交换表名。[SubscriptionSchema](src/Binlog/SubscriptionSchema.php) 分别按 QUERY 默认库补全两端库名，判定订阅范围。双方都在订阅库内时，必须能从历史快照取得两张表。单独使用 SchemaRepository 演进列定义时，交换不改变列结构，无需加载另一张表。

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

[TransactionAssembler](src/Binlog/TransactionAssembler.php) 保留本段行并判断结束方式。[SubscriptionSession](src/SubscriptionSession.php) 和 [CheckpointStore](src/Storage/CheckpointStore.php) 共用 `XaPhase::usesPreparedBranch()`，只对独立的两阶段结束段执行恢复与清理。含 DDL 的普通事务如果出现回滚，内存结构已发生变化，当前会停止并保留旧断点。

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
| 普通 XID、COMMIT，成功的独立 DDL，单阶段 XA 提交 | 按原顺序交付本段的订阅库事件 | `COMMITTED` |
| 普通 ROLLBACK | 保留本段实际记录的订阅库行及原始前后镜像 | `ROLLED_BACK` |
| 两阶段 XA PREPARE | 只持久化准备段和位点 | 等待最终决定 |
| 本段 XA END 后直接 ROLLBACK，未经过 PREPARE | 核对分支标识，保留本段内存中的行，无需查找或删除准备段 | `ROLLED_BACK` |
| 独立的 XA COMMIT 或 XA ROLLBACK 结束段 | 按完整分支标识从 SQLite 恢复准备段的行、顺序和历史结构 | 分别为 `COMMITTED`、`ROLLED_BACK` |
| 已确认没有订阅库事件的结束段 | 无回调，仍按对应事务类型确认进度 | 无公开结果 |

状态描述日志段的结束方式。非事务表的修改可能在回滚后仍生效，也可能出现在独立的日志段。调用方可从 DML 事件的 `getSchema()->engine` 读取当时的引擎。订阅交付时不按引擎删行、不自动交换前后镜像或生成反向 DML，也不拼接独立的日志段。源端未记录的回滚无法交付。语句结束、心跳、XA END 和回滚到保存点均不代表最终结果。

混合引擎事务的验证要分别保存源表最终行、实际日志组和 CDC 回调三份结果。对照每组的错误码、GTID、XA 标识和结束位点，不能仅从客户端发出的 ROLLBACK 推断回调次数。两个版本的 MyISAM 样本在 XA ROLLBACK 后均留下普通 COMMIT 组，按日志交付 COMMITTED，不追加 XA 回滚回调。离线验证与实机采样分别见 [S21 至 S24](RFC.md#rollback-cases) 和 [S36](RFC.md#engine-cases)。

### 如何区分两条 XA 回滚路径（当前实现）

先检查当前日志段的状态，再决定是否访问 [XaStore](src/Storage/XaStore.php)。状态判断不能依赖 SQLite 查找是否成功。

1. 当前段有 XA START 和匹配的 XA END，未 PREPARE 就读到同一标识的 XA ROLLBACK。组装器直接结束本段，`getPrepareGtid()` 为 `null`。只确认当前位点和摘要，不调用 `restore()` 或 `forget()`。缺少 END 或标识不一致则停止。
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
    N -->|是| J["只推进位点与摘要<br/>不删除准备记录"]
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
- 普通空事务只保留末笔边界，累计 1,000 笔或首笔等待满 1 秒后在事件或心跳上刷新。也可合并到下一次立即确认或已验证的轮转。用完整事务结束时冻结的摘要，不能混入下一事务的部分字节。
- 回调中调用 `stop()` 后正常返回会先确认本笔。其他协程请求停止时，下一次处理事件可退出，正常退出会刷新已完成的事务，丢弃尚未交付的部分。停止不会抢占执行中的回调。

<a id="checkpoint-tracker"></a>

#### 跟踪处理进度与持久化边界

在同一连续日志历史中，已持久化位置 ≤ 已处理位置 ≤ 已读取位置。顺序由源端日志文件次序和文件内位置确定。前两者只能落在完整事务或验证通过的文件头边界。`getCheckpoint()` 仅返回 SQLite 状态。[配置契约](RFC.md#checkpoint-policy)与[验收场景](RFC.md#checkpoint-cases)分别约束行为和故障结果。

```mermaid
flowchart TD
    A["SubscriptionSession 验证并交付"] --> B{"回调或决策成功？"}
    B -->|失败| X["停止，不补写"]
    B -->|成功或无需回调| C{"DDL、XA、已验证轮转？"}
    C -->|是| D["合并此前进度，按旧落盘位置提交一次"]
    C -->|否| E["冻结完整边界、时间和摘要"]
    E --> F{"数量、时间到期或正常退出？"}
    F -->|否| A
    F -->|是| D
    D -->|成功| G["更新已落盘位置，清空计数及期限"]
    D -->|失败| X
    G --> A
```

1. [SubscriptionSession](src/SubscriptionSession.php) 处理顺序交付。回调或显式缺失决策完成前，不登记该笔。停止请求在当前回调返回后生效。异常直接离开，不在 finally 中刷新。
2. [CheckpointTracker](src/CheckpointTracker.php) 只保存位置、事务时间、末笔 GTID、摘要、计数和单调时钟期限，不持有待写事务对象。普通非空事务按配置计数，空事务独立计数。取两组首笔到期时间的较早值，任一组达到条件都只写一次，随后清空两组。心跳或半笔事务只能触发检查，不提供新的确认位置。回调期间不持有写事务，不使用后台协程。
3. DDL、XA 各阶段、批准跳过的缺失结束段及已确认文件头直接从最后落盘位置推进。写入前不单独刷新前序 DML。已有准备段与位点同事务删除，批准缺失时只更新断点，保留其他准备段。使用 WAL 和 FULL 同步级别。批次扩大故障后的重复交付范围，不提供下游恰好一次保证。
4. 跳转工作库由 CheckpointStore 标识。只读普通 DML 和空事务时不写工作库断点，也不因计时和正常结束补写。DDL、XA 和轮转仍按顺序提交工作状态。会话把最后完整事务的时间和 GTID 交给 [GtidSeek](src/GtidSeek.php)，正式断点取目标前 B 和对应摘要。只有第二次读完并复核目标组后才允许发布，工作库的中间位置不作为正式起点。验证结果见 [S111 至 S120](RFC.md#checkpoint-results)。

仅同步已提交事务的调用方可以直接过滤回滚。下面的示例假设业务允许忽略所有回滚段。涉及非事务表时，应根据实际业务规则逐行判断。

```php
$cdc->subscribe(function (Transaction $tx) use ($sync) {
    if ($tx->isRolledBack()) {
        return;
    }
    $sync($tx);
});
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
| `cdc_checkpoint` | 单行，源、订阅库、下一读取位置、last_gtid、历史摘要、时间、大小写模式和库级元数据 | 每次实际确认 |
| `cdc_schema` | 每表一行，有序列定义、索引和解码元数据 | 初始化、重置及受影响的 DDL。普通 DML 不重写 |
| `cdc_xa_transaction` | 每个待决分支一行，准备段 GTID、文件和起止位置、版本头、计数和摘要 | 两阶段 PREPARE 插入，结束段确认时删除 |
| `cdc_xa_chunk` | 按 xid、sequence 定位，存放含校验摘要的二进制事件块 | 与分支头和位点同事务写入或删除 |

SQLite 的普通位点 UPDATE 只在当前写连接内复用。带结构头的更新单独准备，两者都检查原 UUID、文件和位点，写事务失败或关闭连接时释放缓存语句。XA 恢复逐块校验并构建独立集合。回调前结束 SQLite 读取，不能依赖回调后的分支记录继续遍历。

表定义通过 `SnapshotCodec::encodeTable()` 与 `decodeTable()` 往返，DDL 确认和 XA 准备共享有序列及表元数据的表示。断点格式为 v7，XA 载荷格式为 v3。各块内复用结构与来源 SQL，按表提取浮点列名。仅将镜像中存在且非 NULL 的浮点值用 `pack('e')` 保存，恢复时按相同列名读取 8 字节小端 DOUBLE。由此消除 PHP 序列化浮点文本造成的舍入，同时保持 BLOB、普通字符串、NULL 和缺列原样。开发阶段只实现当前格式的读写。版本字段用于防止误读，遇到不匹配的记录就停止，不切换到旧解码逻辑，也不自动迁移或重置。独立的 XA COMMIT 和 XA ROLLBACK 都恢复准备段并校验载荷摘要、结构和行数，处理成功后才在同一 SQLite 事务中删除准备段并推进位点。本段直接回滚不涉及待决表。监控接口仅取头部，不读取全部行。

| 中断时刻 | 下次恢复会发生什么 |
|---|---|
| 读到一半或 DDL 只在内存中生效 | 从旧位点重新组装，使用旧表结构 |
| PREPARE 写入中断 | 准备段与位点一起回滚或一起提交，恢复时分别重读或等待结束段 |
| 业务已写入下游，本地尚未提交 | 可能重复回调。两阶段 XA 保留准备段，本段直接回滚从旧位点重新组装 |
| XA COMMIT 或 XA ROLLBACK 已在本地确认 | 位点已越过结束段，待决记录已经删除 |
| 只收到目标文件名，还未验证文件头 | 仍从旧文件恢复，不能提前清理旧文件 |

本地提交与外部业务写入没有共同事务。下游可在自己的业务事务中同时登记结束段 GTID 和处理结果。匿名事务可在同一连续日志历史内用源 UUID、文件名和结束位置识别。源端重建或显式重置后，需要重新核实去重范围。

**重置与清空。** `reset()` 跳过旧快照解码，先在源端采集并验证新起点。随后在一个 SQLite 事务内移除四张 CDC 表、按当前格式建表并写入新快照。任何一步失败都保留原状态。`clear()` 只执行本地移除，保留数据库文件和锁文件。两者均不检查本地待决数。详见 [RFC 管理操作](RFC.md#startup)。

## 6. 资源边界

宽表的列映射和事务行数组都随列数增大，二进制字段在回调前完整解码。[V09](RFC.md#capacity) 通过跨位图边界的多行和独立大字段事务观察进程内存，同时核对最后一列和实际确认位点。

- 正常运行的内存包括订阅库结构、语句映射、单包、当前事件缓存及块编码副本。完整事务按需转入本地文件。
- 待决分支持久化后不必全部驻留内存。SQLite 文件和 WAL 需要预留空间。等待时间不代表回滚，禁止依据年龄丢弃分支。
- 串行回调会把下游等待时间计入消费延迟。回调再访问源库时可能遇到待决 XA 持有的行锁。回调失败应向上传播，保留可重试的断点。
- 文件前缀校验、大事务峰值和积压分支的验证计划见 [RFC 容量验证](RFC.md#capacity)。当前未承诺生产吞吐量。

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
    M --> N[非空事务同步回调一次]
    K -->|普通非空| N
    N --> O[按确认策略落盘]
```

1. 在 TABLE_MAP 使用订阅库的名称归一化规则。与外库共用忽略映射，未知 ID 继续报错。DDL 始终作用于整库。先计物理跨度，再按命中行和 DDL 计事件数。跳转普通行省去具名行对象和缓存，仍验证字段、镜像和限额。XA 在准备时固定行集合，恢复不再次过滤。
2. 软阈值按事件固定开销、字段数量和字符串字节估算，独立于日志硬上限。小事务保留内存数组。溢出后按块顺序追加，块按约 256 KiB 的估算开销拆分，单行可单独超出目标。DDL 对象保留内存引用，混合事务按原位置读取。事件集合只读，数量直接取计数。逆向从末块向前处理，使用相同的缓存策略构建独立结果，全部成功后返回。
3. 在指定本地目录排他创建随机文件，立即 unlink 后再写数据。每块含首尾长度和校验摘要，迭代器独立定位。强杀后由系统回收打开的匿名文件。只有最后一个集合或迭代器释放后文件才真正关闭。不通过文件名重开，不清扫目录，不复用 GTID 跳转工作库。文件出错停止，正式恢复只依赖 SQLite 和源端日志。
4. 临时文件和 XA 复用块编码。每块独立保存结构、SQL 字典和有序行，浮点按二进制往返。XA 头记录版本、时间、行数、块数、字节数及分支摘要。恢复先检查限额，再按连续序号核对各块、总量和分支摘要；损坏不能降级为缺失。零行分支有头无块。准备写入、结束删除及管理操作均由 CheckpointStore 在原有 SQLite 事务内完成。工作库按头的来源读取原库或本地块，正式发布先删除已结束旧分支再合并新头和块，允许重用 XID。无自动压缩或 VACUUM。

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
| WhereBuilder | 从当前 before 选唯一键，给出按索引顺序排列的列和值，只供 UPDATE、DELETE 使用 |
| ValueEncoder | 按历史 Column 和已解码值产生 SQL 表达式及其绑定值。SET、VALUES 和 WHERE 共用相同规则 |
| Sql | 保留模板、参数和生成时已知的参数位置，负责按需输出纯文本 |

**SQL 生成只看当前事件。** INSERT 按 `Table::columns()` 顺序从 after 取全部可写列。与 DELETE 逆向检查共用可写列定义，排除 `isVirtual()` 和 `isStored()`，用 `array_key_exists` 区分缺列与 NULL。DELETE 仅取 before 中的定位列。

浮点正零和负零按符号区分。UPDATE 读取当前事件的 `getChangedColumns()`，移除生成列，按历史列序从 after 取值写入 SET。没有可写变化则拒绝生成。对 `attributes->onUpdate` 标识的时间列，已变化或仅在 after 出现时显式赋值，两侧都有且相等时自赋值，缺少 after 值时拒绝生成。自赋值不占参数，避免执行时自动写入当前时间。参见 [MySQL 自动更新时间列](https://dev.mysql.com/doc/refman/8.4/en/timestamp-initialization.html)。

**定位始终读取当前 before。** 例如 id 从 100 改为 200，逆向事件的 before.id 为 200、after.id 为 100，因此相同的生成逻辑会写回 100 并定位 200。WhereBuilder 先检查 PRIMARY，再依次检查 `Table::indexes()` 中的其他唯一索引。各键必须由完整的 NOT NULL 普通列构成，排除前缀、表达式、生成列和含缺失值或 NULL 的候选。只选一个合格键，不拼接不同索引的部分列。SET 参数始终先于 WHERE，见 [S52](RFC.md#sql-cases)。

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
| ENUM、SET | `CAST(? AS UNSIGNED)`，历史成员对应的序号或掩码十进制字符串 | 按声明顺序精确匹配，不能唯一还原时拒绝生成 |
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

[GtidLocator](src/Binlog/GtidLocator.php) 从目标 GTID 事件的物理起点 B 加上 `transaction_length` 得到 E，校验 E 不超过本次读取上限，并读到恰好结束在 E 的事件。长度缺失、越界或提前遇到下一组均停止。普通与带标签的组分别读取长度字段，格式参见 [MySQL GTID 事件](https://github.com/mysql/mysql-server/blob/8.4/libs/mysql/binlog/event/control_events.cpp#L437-L545)。不能把遇到的第一条 QUERY 当成整组结束，尤其要覆盖 DDL 和行混合的组。不能证明完整边界、日志断档或目标不可达时停止。定位结果是 B、E 及对应边界的历史摘要，不能用扫描到 H 时的摘要代替。

### 8.2 从既有状态前移

`seekToGtid(string $gtid, ?callable $onMissingXa = null): Checkpoint` 要求原断点有效且 B 不早于 C。先核对原订阅身份和位置，原历史摘要随前移流验证，未命中时也须核验。把 C 的快照和待决记录作为独立演进的起点。在 `[C, B)` 复用原有结构演进、事务组装与 XA 规则。位置和摘要按每个实际经过的完整日志组或轮转更新，不交付业务事件。第二次读取在 B 冻结状态，继续校验到 E 并比较两次目标组摘要，但不得把目标组的 DDL 或 XA 提前应用到候选状态。

- 普通 DML 不投递。DDL、库级状态、外键检查、表名归属与正常消费相同。未支持的 DDL 中止操作。
- PREPARE 保存历史载荷。独立结束段必须有完整准备记录，校验后只从候选状态移除。`seekToGtid(string $gtid, ?callable $onMissingXa = null)` 对缺失记录复用第一阶段决策。仅布尔 true 允许继续，损坏始终停止。所有决策只影响候选状态，失败重试可能再次询问。目标恰为结束段时，应保留它将使用的准备记录。
- 选择独立临时 SQLite 保存演进状态，避免全部待决 XA 同时加载到 PHP。扫描期间不占用正式库写事务。最终以原断点为条件，在正式库同一写事务中替换位置、摘要、结构与待决集。临时库只作工作副本，不通过重命名覆盖运行中的 WAL 数据库，也不作为恢复来源。

目标就是下一组时无需提前消费。若 GTID 位于 C 以前或在 H 以内找不到，返回定位失败，不回退、不转为最新起点。验证见 [S73 至 S75](RFC.md#phase3-cases)。

### 8.3 在指定日志组后重建

`reset(?string $afterGtid = null): Checkpoint` 省略参数时继续走现有最新起点路径。指定 GTID 时无需旧断点。用户明确放弃至 E 为止的日志，包括该组、不再沿用的结构以及全部旧准备段。允许重新读取仍保留的历史，不保证任何历史位置都能与当前结构配对。

1. 在同一源的保留日志中定位完整目标。只要求能校验目标组边界及 E 的历史，不要求使用 SchemaRepository 演进被放弃的 DDL。重置不提供对日志损坏或截断的绕过。
2. 采集前后分别记录 P0、P1，核对源身份、库名和大小写模式。采集后重新读取日志清单，供 E 到 P0 的轮转检查使用，定位上限 H 保持不变。P0 不早于 H。对 `[P0, P1)` 应用现有采集窗口检查。应用启用的级联外键检查同样生效。
3. 另外校验 `[E, P0)` 的历史连续性和结构适用性，包含定位期间 H 之后新增的日志。明确的行事务、XA 控制和确认不影响订阅结构的事件可经过。发现相关 DDL、影响范围不明或无法证明结构稳定时拒绝发布。即使后来改回相同结构，中间行也可能使用别的版本。未写入日志的结构变化由调用者确认。
4. 使用 E 及其摘要、最新采集的适用结构和空待决集原子重建。E 之后的日志只用于验证，不能当作已经消费。准备段在 E 之前、终态在 E 之后的分支，由下一次 `subscribe()` 按第一阶段处理，不能伪造空准备段。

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

### 8.4 定位优化和历史快照评估

先以顺序扫描为对照，记录文件数量、扫描字节、定位耗时和内存。[PreviousGtids](src/Binlog/PreviousGtids.php) 读取[文件头集合](https://github.com/mysql/mysql-server/blob/8.4/sql/rpl_gtid_set.cc#L1279-L1362)。优先探测最新文件，再按[文件头二分策略](#header-search)筛选候选。文件头不可靠时回到逐文件验证。若后续增加索引，仅将完整 GTID 映射到候选文件和范围，必须在同一源及同一日志历史下重新验证。命中索引不能替代 C 至 B 的演进、E 至 P0 的适用性检查或前缀摘要校验。索引失效时可重新定位，不能以旧缓存确认进度。

历史快照评估以可独立恢复为标准。比较仅导出表结构与完整导出源身份、库名、大小写模式、位点摘要、有序结构、待决 XA 载荷及版本的差异。需评估能否在同一 SQLite 读快照下取得一致状态，导入后能否验证历史并重现跨起点事务。不在本阶段预设文件格式或开放导入 API。验收见 [S79、S80](RFC.md#phase3-cases)。

### 8.5 三阶段共用约束与增量发布

- 阶段一的缺失决策与阶段三的跳转共用事务处理逻辑。区分真实空记录与缺失。只比较结果是否严格等于 true。订阅时先合并确认未刷新的完整事务及核准的结束段，再响应停止。拒绝或异常绝不触发尾部刷新。
- `forgetPendingXa(string $xid): void` 在订阅锁内按查询返回的 XID 原串原子删除单条本地准备记录，不解析其他写法，不执行源端命令、不改变位点。重复 PREPARE 仅对 XID 唯一性冲突报 `XA_ALREADY_EXISTS`，不覆盖旧值。待决查询从分支头返回 `payload_bytes`，不解码行。结构刷新后旧 XA 的 SQL 仍用历史列名，目标结构由调用方核对。
- 阶段二的 SET 空集合仅在无歧义时编码为掩码 0。先判定实际可写变化，再处理时间列自赋值。定位字符集和 COLLATE 必须来自同一历史列。
- 跳转在主库同目录独立暂存，锁文件登记随机后缀 `.seek.<32 位十六进制>`。释放锁时清理工作库及其附属文件，若进程中断，下次持锁者只清理已登记的文件。只记录新准备段和旧记录删除标记。按临时新增、删除标记、原库的顺序读取。原分支结束后同名重用不能使已删除的旧载荷重新可见。
- 最终将暂存文件通过 ATTACH 作为只读来源。正式库一个写事务内核对原断点、按标记删除旧 XID、用 INSERT SELECT 合入新记录并更新结构和位点。WAL 下不依赖跨库写事务的原子性，避免载荷经过 PHP 全量复制。临时文件永远不是恢复依据。指定起点重置要求当前目标库存在，无法采集时不发布。

对应验收见 [S81 至 S90](RFC.md#review-xa)。

<a id="finite-scan"></a>

### 8.6 有限范围扫描与发布边界

[BinlogScanner](src/Binlog/BinlogScanner.php) 负责按文件和位置截取复制流。复用 ReplicationConnection 的前缀校验和 BinlogHistory 的连续性、轮转及摘要规则。有限范围到达终点就停止，不预取下一条业务事件。正常 EOF 未到终点报 HISTORY_MISMATCH，网络故障向上传递。心跳只表示连接活动。实时订阅沿用无限流。验收见 [S91 至 S100](RFC.md#scan-cases)。

| 内部模式 | 解析的事件体 | 使用位置 |
|---|---|---|
| HEADER | 格式描述、轮转 | 断点前缀 |
| GTID | 另取普通、匿名和带标签的 GTID，按需读取 PREVIOUS_GTIDS 原始集合 | 定位、发布前复核 |
| SCHEMA | 另取 QUERY | 采集窗口、结构适用性 |
| FULL | 全部已支持事件 | 实时订阅、C 至 B 的候选演进 |

```mermaid
flowchart TD
    A["Bootstrap 与 GtidSeek"] --> L["GtidLocator 选候选文件并验证目标组"]
    L --> S["BinlogScanner 截取有限区间"]
    A --> S
    S --> R["ReplicationConnection 读取物理事件"]
    R --> D["EventDecoder 按模式解码"]
    S --> H["BinlogHistory 核对位置、轮转和摘要"]
    H --> P["Bootstrap 判断结构适用性和采集窗口"]
    H --> T["SubscriptionSession 演进 C 至 B"]
    T --> W["CheckpointStore 工作库增量与原子发布"]
    P --> W
```

四种模式共享事件头、CRC、物理位置和摘要校验。模式不改变原始字节，不向用户暴露配置。字段解码仍由 SchemaDecoder 及 RowDecoder 按实际需要执行。管理入口将单个 GTID 解析为 [GtidIdentifier](src/Binlog/GtidIdentifier.php)，精确比较 UUID、可选标签及序号。普通订阅无需为每笔事务构造定位对象。[GtidBoundary](src/Binlog/GtidBoundary.php) 保存 B、E 和各自的摘要。第二条流到 B 时切换到 GTID 模式，B 之后只续算校验用的摘要，不能把 E 写成跳转后的断点。

```mermaid
flowchart TD
    A["固定 H，查找完整 GTID"] --> B{"在允许范围内命中？"}
    B -->|否| C["有 C 则先检查原断点历史，再报告未命中"]
    B -->|是| D["记录 B 前摘要，按组长度计算 E"]
    D --> E{"E 在 H 内且物理组完整？"}
    E -->|否| X["停止，不发布"]
    E -->|是| F{"操作"}
    F -->|seek 且 C 小于 B| G["第二条流校验 C，演进至 B，冻结候选状态"]
    G --> H["同一条流继续到 E，仅核对目标，不交付"]
    H --> I{"两次 B 与 E 摘要一致？"}
    I -->|否| X
    I -->|是| J["发布 B 和候选状态"]
    F -->|seek 且 C 等于 B| K["校验 C 摘要，返回原断点"]
    F -->|reset| L["重新采集，校验 E 至 P0 及采集窗口"]
    L --> M["发布 E、当前结构及空待决集"]
```

GtidLocator 在查找阶段允许用文件头缩小范围。命中后必须在本文件内完成，排除 STOP、轮转、另一 GTID 和错误终点。支持的物理组尾类型为 QUERY、XID、XA_PREPARE。XID、XA_PREPARE 提前出现也必须停止。QUERY 可能是组内 DDL，仍以声明长度为准，不要求解析目标 DDL。未提供长度、目标超出 H 或确实未找到报 INVALID_POSITION。损坏的长度编码报 BinlogException，保留驱动异常作为前因。遇到无法判断的历史 QUERY，由 Bootstrap 将 SchemaException 转为附文件和下一位置的 BootstrapException。

重置时 E 至 P0 的结构检查与 P0 至 P1 的采集窗口使用不同规则。从文件头重新验证 E 的前缀摘要后，共用一次有界扫描，必须准确经过 P0 才能切换窗口规则。P1 只作验证，发布时仍用 E 的摘要。禁止将 H 随新清单向后移动。跳转时，原断点摘要随原复制流检查，目标之前的确认只写工作库。发布后即使清理失败也不能把已提交的状态报告为失败。锁保留未清理文件的登记，下一次获取锁重试，旧登记未清除时拒绝登记新文件，始终释放锁。

<a id="header-search"></a>

### 8.7 文件头定位、采集并发与轮转发布

[验收范围](RFC.md#recovery-cost)沿用同一源、固定清单和上限 H。到达目标文件后若提前轮转，扫描器在交出该事件前停止。允许真实轮转事件本身恰好到达终点。只在真正经过 C 时核对摘要，未命中且未验证 C 时才补读。跳转成功仍要用演进流独立复核，避免两次读取之间日志发生变化。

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
    G -->|是| H["返回 B、E 和两处摘要"]
    G -->|否| I["必要时核对 C，再报告未命中"]
```

在同一连续日志历史中，[PREVIOUS_GTIDS 表示之前日志的 GTID 集合](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-lifecycle.html)。以完整 UUID、标签、序号检查成员关系。区间按左闭右开解析，完整检查所有标识、范围和尾部后才允许作出肯定或否定判断。未知编码只影响筛选，不得掩盖物理历史错误。顺序检查时 true 排除本文件，false 允许扫完本文件后早停，null 只允许继续按实际事件查找。无需维护持久化索引。

字典查询和 P0、P1 仍由主连接负责。有索引表达到 32 张且已处于协程时，由主连接和至多 3 个临时连接分担 SHOW CREATE TABLE。各工作协程独占连接，核对 UUID、数据库、版本及大小写模式，沿用主连接配置和固定会话设置。只共享待处理表序列和按表名存放的结果。完成后按原顺序合并，遇错停止分配，等所有任务退出后传播首个错误。所有辅助查询及关闭均在 P1 之前完成。保留索引次序和显式算法，以便日后切换引擎时正确演进。

```mermaid
flowchart TD
    R["验证到新文件的轮转依据"] --> F["验证格式描述，暂存其结束位置与摘要"]
    F --> N{"下一事件"}
    N -->|心跳| N
    N -->|流中断| O["保留旧断点"]
    N -->|PREVIOUS_GTIDS| P["合入文件头摘要，确认集合末尾"]
    N -->|其他物理事件| D["仅确认格式描述末尾"]
    D --> T["按正常流程处理该事件"]
    P --> T2["从下一事件继续"]
```

轮转在原 SQLite 位置及摘要字段内发布。文件头按物理字节验证，即使集合编码无法用于加速查找也保留原始摘要。仅当有后续物理事件时才知道集合是否缺失。等待期间不得跨文件提交待刷新的事务或提前覆盖原断点。FDE 的 created 时间已包含在摘要中。相同前缀仍无法证明历史从未重建。仍不加入头尾弱校验、XA 压缩或自动 VACUUM。
