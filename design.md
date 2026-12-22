# MySQL CDC 设计说明

**开发草案**　[验收场景和待决问题](RFC.md) · [入口](src/MysqlCdc.php) · [配置](src/Config.php) · [逆向事件与 SQL 提案](#sql-design)

> 本文描述以 `734f6c7` 为基线的开发工作区。「提案」表示尚未定稿。各分支的验证进度见 [RFC 状态表](RFC.md#verification)。

一次订阅对应一个源实例、一个数据库和一个本地 SQLite 文件。目标是在停机期间发生多次改表、日志轮转或 XA 分支交错时，仍按每笔事务发生时的字段含义交付数据。

**恢复的基本要求**是从上一次本地提交继续时，能解释下一条日志，也能完成所有已经读过但尚未结束的 XA 分支。为此，位点、有序表结构和待决 XA 必须一起恢复。

调用契约见 [RFC 第 1 节](RFC.md#scope)。公开入口负责参数类型、协议范围和订阅互斥。组件不推测调用意图，不为错误顺序补做操作，也不为内部类的任意组合维护兼容行为。数据完整性检查覆盖实际的源端事件和本地恢复状态。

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
    I --> J["SubscriptionSession 管理交付与确认"]
    J --> K["CheckpointStore 原子保存恢复状态"]
```

| 入口 | 使用者得到什么 | 何时更新 SQLite |
|---|---|---|
| `initialize()` | 经校验的起点和对应结构，返回后释放锁 | 首次采集成功后 |
| `reset()` | 独立采集并返回新断点，释放锁 | 新起点验证成功后原子重建订阅 |
| `clear()` | 仅清空本地订阅 | 在同一事务内移除三张 CDC 表 |
| `events()` | 实例级原始事件，含其他库、控制事件及校验码 | 可建立起点，迭代不确认进度 |
| `rows()` | 订阅库的具名行，可能来自最终回滚的事务 | 同上，DDL 仅在本次迭代内演进 |
| `subscribe($callback)` | 按结束段顺序交付的 `Transaction`，内含有序业务 `Event` | 业务确认、XA 各阶段、空事务刷新和已验证的轮转 |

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
| SubscriptionSession | 管理停止请求、交付、空事务批次和已确认边界 |
| CheckpointStore、XaStore | 前者提交本地事务，后者使用同一连接保存和恢复待决分支 |

Schema 不依赖复制连接、SQLite 或业务回调。存储层消费结构变更结果，不重新解析 SQL。同一份状态由一个模块维护，读取位置与已确认位置分别由历史跟踪和订阅会话持有。

### 并发边界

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
    B --> E["按配置检查 XA 和外键<br/>读取元数据后取得 P1"]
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

[Bootstrap](src/Bootstrap.php) 在读表结构前后各采样一次。采集连接克隆调用方配置，固定使用 utf8mb4，并设置会话引号和转义规则。由 [SchemaSnapshotReader](src/SchemaSnapshotReader.php) 使用同一连接的查询方法，通过字典和 `SHOW CREATE TABLE` 取得列序、类型、字符集、生成列、索引顺序、引擎与库表排序规则。

若 P0 至 P1 只有可识别的普通 ROW 事务，窗口内表结构未改变。保存 P0 可以交付采集期间的写入。保存 P1 会漏掉这些写入。[BinlogHistory](src/Binlog/BinlogHistory.php) 对整个实例的窗口做保守判断，遇到 DDL、XA、未知事件、跨文件或回退就停止此次采集。失败后需重新尝试。

两个可选检查均默认关闭，只在首次采集和 `reset()` 时执行。

- `setCheckPendingXa(true)` 执行实例级 `XA RECOVER`，需要 `XA_RECOVER_ADMIN`。任一库存在待决分支就拒绝采集。关闭时若准备段早于起点，后续遇到未知结束段会停止。
- `setCheckCascadingForeignKeys(true)` 拒绝目标库已有的 CASCADE、SET NULL 外键。检查不覆盖以后新增的外键，组件不合成源端没有记录的级联行。

Group Replication 的采集窗口尚未专项验证。运行时能识别某类事件，不代表它足以证明采集前后结构一致。当前窗口遇到 `TRANSACTION_CONTEXT`、`VIEW_CHANGE` 或 `IGNORABLE` 会停止采集。先保留原断点，后续按 [V06](RFC.md#capacity) 取得实际事件序列再决定放行范围。

### 为什么恢复要重读文件头

同一源可能重置日志并复用文件名和字节位置。仅校验 UUID、文件名和长度，可能把旧列序套在另一段历史上。当前做法如下。

1. 先查日志清单和大小。缺文件报 `BINLOG_PURGED`，超出范围报 `INVALID_POSITION`。恢复时允许目标库已经被删除，以便按序处理后续 DROP 和重建。
2. 从该文件位置 4 起检查事件长度、边界和适用的 CRC32。格式描述中的文件使用标记会随关闭变化，计算摘要时清除此位。模拟轮转和心跳不参与摘要。
3. 按事件计算 `SHA256(上一次摘要的十六进制文本 || 当前事件字节)`，首项的前值为空串。文件起点 4 特殊处理，以格式描述为锚。摘要不符报 `HISTORY_MISMATCH`。
4. 独立 `initialize(RESUME)` 用临时复制连接校验。流式恢复在实际复制连接上先校验再续读，输出初始模拟轮转和格式描述，跳过已确认的业务事件。首次采集仅在需要另开正式复制连接时重新校验起点。

**成本与边界**　校验开销随当前文件已读字节数增长，历史行无需重新映射。只校验当前文件已读部分。若日志重建后这部分字节完全相同，尤其断点刚到位置 4 时，摘要无法区分两次历史。源端未写入日志的 DDL 也无法据此发现。

### 断点校验与心跳

将本地记录有效性和远端日志连续性分两步判断。对持久化的 v5 断点，`history_digest` 必须是 64 个小写十六进制字符。`getCheckpoint()` 及恢复加载先检查格式，缺失或非法报 `INVALID_SCHEMA`。格式正确但源端计算结果不同才报 `HISTORY_MISMATCH`。禁止从当前源端补造旧摘要。

[ReplicationConnection](src/Protocol/ReplicationConnection.php) 使用复制心跳。请求间隔为 `min(timeout / 2, 上限)` 秒，`subscribe()` 上限 1 秒，`events()` 和 `rows()` 上限 30 秒。以默认 15 秒读超时为例，分别请求 1 秒和 7.5 秒。调度和网络延迟会影响实际到达时间。读取超时向上传播，由调用方决定何时续读。

- 追平日志后，心跳可唤醒停止检查和已确认空事务的到期刷新。没有待刷新的事务时不写 SQLite。心跳自身不触发业务回调，也不能结束事务。
- 历史扫描与实时跟踪统一排除 `HEARTBEAT`、`HEARTBEAT_V2`。在检查物理事件位置之前识别心跳，同步排除在复制层的扫描进度计算之外。不能把心跳报告的位置当作已验证字节，也不能让心跳掩盖真实事件断档。
- 只在验证固定历史前缀时记录最后一次物理进展时间。连续收到心跳却没有读到目标位置时，在心跳到达时检查距上一次物理进展的时间。达到配置的读取超时后抛出 `RuntimeException`，报告目标位置和最后的物理位置，保留断点。总扫描耗时可以超过一次读取超时。追平后的正常空闲订阅不适用此上限。

心跳到达时才检查无进展时长。若心跳间隔稳定为 H，检测通常发生在 `timeout` 到 `timeout + H` 之间，网络延迟和协程调度可能继续推迟检测。无报文到达时走单次读取超时。两种超时均不推进断点，具体时序见 [S30](RFC.md#heartbeat-cases)。

首次流式 AUTO 在 P0 = P1 时用正式 serverId 和该入口的心跳周期校验前缀，先原子保存初始断点，再从同一生成器输出模拟轮转、格式描述和后续物理事件。即使 P1 之后立即有写入，也不能多调用一次 next()。写入失败、提前释放和异常退出均由会话关闭连接。P0 < P1 时保留临时窗口校验和正式连接重读两步，不缓存窗口事务，不从 P1 跳读。独立初始化和重置不保留连接。见 [V01](RFC.md#capacity)。

字典按库批量读取列和索引。对有索引的表保留 SHOW CREATE TABLE，保证声明次序和显式算法可恢复。[V05 实测](RFC.md#baseline) 的查询次数随有索引的表数线性增加。采集仍使用同一条连接。

### 实时连续性

[BinlogHistory](src/Binlog/BinlogHistory.php) 在返回原始事件或送入结构解码前验证实时事件。历史扫描和实时读取共用物理边界检查，普通事件的结束位置应等于已读位置加原始事件长度。实际 ROTATE 和 STOP 也需要验证。断档、重叠或回退时先报 `HISTORY_MISMATCH`，不能把错误事件交给字段映射、事务组装或确认逻辑。详见 [S40、S41](RFC.md#continuity)。

复制连接在前缀验证后再次输出起始模拟轮转和格式描述，供下游设置文件和版本。它们不重复计入摘要，断点为 4 时读取位置移到格式描述末尾。模拟轮转和心跳不按普通物理事件计长。格式描述的使用标志在 CRC 与历史摘要计算前采用相同的规范化规则。

### 文件轮转

轮转必须处在事务边界。真实 ROTATE 声明目标文件。源端正常重启可能只留下 STOP，再由复制连接发出模拟轮转。缺少 STOP 时，仅当启动时的日志清单证明旧文件大小等于已读位置且目标是紧邻后继，才接受该模拟跳转。

目标必须从位置 4 开始。验证目标格式描述及其结束位置后，才提交新文件、位置 4 和新摘要。保留最近确认的事务时间、表结构和待决 XA。若此前失败，仍需源端保留旧断点文件。参见 [S02、S07、S12](RFC.md#scenarios)。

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

**提案**　后续可用 `getDdlOperations()` 提供按语句顺序排列的操作列表，每项描述操作类型、目标库表、分区名和可选的交换表。多子句 ALTER 可以有多个操作。API 名称与返回类型尚未确定，当前可取 `getSql()`。验收先约定可观察的数据和行为，见 [RFC DDL 示例](RFC.md#ddl-examples)。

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

### 如何区分两条 XA 回滚路径

先检查当前日志段的状态，再决定是否访问 [XaStore](src/Storage/XaStore.php)。状态判断不能依赖 SQLite 查找是否成功。

1. 当前段有 XA START 和匹配的 XA END，未 PREPARE 就读到同一标识的 XA ROLLBACK。组装器直接结束本段，`getPrepareGtid()` 为 `null`。只确认当前位点和摘要，不调用 `restore()` 或 `forget()`。缺少 END 或标识不一致则停止。
2. 读到独立的 XA 结束段，当前没有活动分支。必须恢复已持久化的准备段。记录存在且订阅行数为零才可跳过回调。缺失报 `XA_NOT_FOUND`，校验失败报 `INVALID_XA`。这两种失败都不能转为第一条路径。
3. 起点之前已准备的分支也遵守第二条规则。`XA RECOVER` 可以发现分支标识，无法补出准备段的行与涉库范围。即使怀疑仅涉及外库也不能直接跳过。[S16](RFC.md#scenarios)、[S24](RFC.md#rollback-cases)、[S25](RFC.md#review-cases) 分别检查起点、记录完整性和本段状态。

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
    D -->|缺失或损坏| X
    D -->|有效| E{"有订阅库事件？"}
    M --> E
    E -->|无| F["普通空事务可批量确认<br/>XA 立即确认"]
    E -->|有| G["按结束标记确定状态<br/>校验镜像并同步回调"]
    G -->|抛异常| X
    G -->|正常返回| H["原子更新位点及摘要<br/>两阶段 XA 同时删除准备段"]
    H -->|写入失败| X
```

- 两种最终结果执行相同的行镜像检查和确认规则。遇到未知事务边界、无法安全处理的结构变化或镜像校验失败时停止。独立 XA 结束段缺失准备记录时不能当成空分支。
- 回调期间持有订阅锁，不持有 SQLite 写事务。回调内读取的是上次已提交的断点。订阅层只同步调用一次回调，忽略返回值。抛异常会中断交付，正常返回后写入确认。异步工作由调用方负责，见 [RFC 确认规则](RFC.md#rollback)。
- 有事件的事务在回调成功后立即确认。两阶段 XA 只在结束段确认时删除准备段。外库 XA 也保存空的准备记录，以便识别结束段。
- 普通空事务只在内存保留最后一笔，累计 1,000 笔或首笔等待满 1 秒后在事件或心跳上刷新。也可合并到下一次立即确认或已验证的轮转。用完整事务结束时冻结的摘要，不能混入下一事务的部分字节。
- 回调中调用 `stop()` 后正常返回会先确认本笔。其他协程请求停止时，下一次处理事件可退出，正常退出会刷新已完成的空事务，丢弃尚未交付的部分。停止不会抢占执行中的回调。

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
| `cdc_checkpoint` | 单行，源、订阅库、下一读取位置、历史摘要、时间、大小写模式和库级元数据 | 每次实际确认 |
| `cdc_schema` | 每表一行，有序列定义、索引和解码元数据 | 初始化、重置及受影响的 DDL。普通 DML 不重写 |
| `cdc_xa_transaction` | 每个待决分支一行，准备段 GTID、位点、版本头、校验摘要和二进制载荷 | 两阶段 PREPARE 插入，结束段确认时删除 |

SQLite 的普通位点 UPDATE 只在当前写连接内复用。带结构头的更新单独准备，两者都检查原 UUID、文件和位点，写事务失败或关闭连接时释放缓存语句。XA 恢复先校验摘要和行数，按下标将行记录替换为事件，保留顺序。载荷仍需完整反序列化，内存取决于最大分支。

表定义通过 `SnapshotCodec::encodeTable()` 与 `decodeTable()` 往返，DDL 确认和 XA 准备共享有序列及表元数据的表示。断点格式为 v5，XA 载荷格式为 v2。准备和恢复各按表提取一次浮点列名。仅将镜像中存在且非 NULL 的浮点值用 `pack('e')` 保存，恢复时按相同列名读取 8 字节小端 DOUBLE。由此消除 PHP 序列化浮点文本造成的舍入，同时保持 BLOB、普通字符串、NULL 和缺列原样。开发阶段只实现当前格式的读写。版本字段用于防止误读，遇到不匹配的记录就停止，不切换到旧解码逻辑，也不自动迁移或重置。独立的 XA COMMIT 和 XA ROLLBACK 都恢复准备段并校验载荷摘要、结构和行数，处理成功后才在同一 SQLite 事务中删除准备段并推进位点。本段直接回滚不涉及待决表。监控接口仅取头部，不读取全部行。

| 中断时刻 | 下次恢复会发生什么 |
|---|---|
| 读到一半或 DDL 只在内存中生效 | 从旧位点重新组装，使用旧表结构 |
| PREPARE 写入中断 | 准备段与位点一起回滚或一起提交，恢复时分别重读或等待结束段 |
| 业务已写入下游，本地尚未提交 | 可能重复回调。两阶段 XA 保留准备段，本段直接回滚从旧位点重新组装 |
| XA COMMIT 或 XA ROLLBACK 已在本地确认 | 位点已越过结束段，待决记录已经删除 |
| 只收到目标文件名，还未验证文件头 | 仍从旧文件恢复，不能提前清理旧文件 |

本地提交与外部业务写入没有共同事务。下游可在自己的业务事务中同时登记结束段 GTID 和处理结果。匿名事务可在同一连续日志历史内用源 UUID、文件名和结束位置识别。源端重建或显式重置后，需要重新核实去重范围。

**重置与清空。** `reset()` 跳过旧快照解码，先在源端采集并验证新起点。随后在一个 SQLite 事务内移除三张 CDC 表、按当前格式建表并写入新快照。任何一步失败都保留原状态。`clear()` 只执行本地移除，保留数据库文件和锁文件。两者均不检查本地待决数。源端 `XA RECOVER` 仅用于判断新起点能否安全采集。详见 [RFC 管理操作](RFC.md#startup)。

## 6. 资源边界

宽表的列映射和事务行数组都随列数增大，二进制字段在回调前完整解码。[V09](RFC.md#capacity) 通过跨位图边界的多行和独立大字段事务观察进程内存，同时核对最后一列和实际确认位点。

- 正常运行的内存主要由订阅库结构、当前语句映射和当前事务决定。单笔大事务必须完整组装。XA 序列化、恢复期间还会产生载荷副本。
- 待决分支持久化后不必全部驻留内存。SQLite 文件和 WAL 需要预留空间。等待时间不代表回滚，禁止依据年龄丢弃分支。
- 串行回调会把下游等待时间计入消费延迟。回调再访问源库时可能遇到待决 XA 持有的行锁。回调失败应向上传播，保留可重试的断点。
- 文件前缀校验、大事务峰值和积压分支的验证计划见 [RFC 容量验证](RFC.md#capacity)。当前未承诺生产吞吐量。

<a id="sql-design"></a>

## 7. 事务逆向事件与单条 SQL（提案，尚未实现）

[Transaction](src/Transaction.php) 管理一笔事务内的事件顺序，[Event](src/Event.php) 描述一次变化，`Sql` 提供同一语句的两种输出。调用方可独立使用逆向事件，无需连接 MySQL。两个转换入口都在交付后按需调用，不改变组装过程、XA 载荷或确认逻辑。公开契约见 [RFC](RFC.md#sql-replay)，验收见 [S51 至 S60](RFC.md#sql-cases)。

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

`getEvents()` 保持现有语义。`toBackEvents()` 从原列表末尾向前读取，按访问顺序向局部数组追加新建的 DML 事件，结果从下标 0 开始。遇到不可逆事件即抛异常，全部成功才返回 `list<Event>`。不使用逐项交付的生成器，不合并同一主键的多次变化。原下标 i 在结果中的下标为 `n - 1 - i`，n 为原事件数。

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

UPDATE 读取当前事件的 `getChangedColumns()`，移除生成列，按历史列序从 after 取值写入 SET。没有可写变化则拒绝生成。对 `attributes->onUpdate` 标识的时间列，已变化或仅在 after 出现时显式赋值，两侧都有且相等时自赋值，缺少 after 值时拒绝生成。自赋值不占参数，避免执行时自动写入当前时间。参见 [MySQL 自动更新时间列](https://dev.mysql.com/doc/refman/8.4/en/timestamp-initialization.html)。

**定位始终读取当前 before。** 例如 id 从 100 改为 200，逆向事件的 before.id 为 200、after.id 为 100，因此相同的生成逻辑会写回 100 并定位 200。WhereBuilder 先检查 PRIMARY，再依次检查 `Table::indexes()` 中的其他唯一索引。各键必须由完整的 NOT NULL 普通列构成，排除前缀、表达式、生成列和含缺失值或 NULL 的候选。只选一个合格键，不拼接不同索引的部分列。SET 参数始终先于 WHERE，见 [S52](RFC.md#sql-cases)。

### 7.3 让预处理与纯文本保持一致

MySQL 的[参数标记](https://dev.mysql.com/doc/refman/8.4/en/prepare.html)只能放在数据值的位置。库、表、列逐段加反引号，内部反引号加倍。字符集名从支持的历史字符集中选择，精度、标度从结构化列定义取得。DML 中没有来自原始查询的 SQL 片段。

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

逆向列表额外持有与原事件数量相同的新事件对象，共享历史结构。只有逐条调用 `toSql()` 才分配相应模板和参数。收集整笔 SQL 会增加内存消耗，十六进制参数的字符数是源字节数的两倍。

执行两种 DML 都假设目标结构及起始行状态匹配、连接使用 utf8mb4、`time_zone='+00:00'`、SQL_MODE 接受相应值。显式恢复自增列的 0 需要 `NO_AUTO_VALUE_ON_ZERO`。组件不修改会话、不切换库名、不自动处理冲突。参见 [MySQL 时间类型](https://dev.mysql.com/doc/refman/8.4/en/datetime.html) 和 [SQL 模式](https://dev.mysql.com/doc/refman/8.4/en/sql-mode.html)。

DDL 原文可能依赖源会话的默认库和解析模式。事件上的订阅库名不足以重建全部上下文，且许多 DDL 会[隐式提交](https://dev.mysql.com/doc/refman/8.4/en/implicit-commit.html)。因此保留原文供审阅，不解析其中的问号，也不通过改写 DDL 生成逆操作。回滚状态、XA 终态与回调确认继续遵循[第 4 节](#transaction-status)，不新增 SQL 生成专用的订阅分支。
