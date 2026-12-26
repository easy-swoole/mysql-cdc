# 历史验证记录

这里保留各轮当时的契约、测试环境和测量结果。当前行为及验收范围见 [RFC](../RFC.md#verification)，最新基线见[验证记录](../RFC.md#baseline)。

这里按原记录的先后关系由近及远排列。每段中的“本轮”“当前”和工作区均指该次执行时的版本。未记录提交号的批次保留原测试环境和范围，不按相邻提交推定。套件、版本与专项复跑存在重叠，历史数据不累计为当前成绩。

| 查找方向 | 记录 |
|---|---|
| v11 的历次回归 | [停止、确认和结构复用](#session-results) · [换源通知](#source-notification-results) · [订阅源状态](#source-state-results) · [管理选址与断线地址](#source-address-results) · [结构演进与订阅边界](#evolution-results) · [物理边界与轻量读取](#position-results) · [v11 主键和批量采集](#primary-results) |
| 旧索引方案 | [v10 与 GIPK](#key-part-results) · [分权](#index-lifecycle-results) · [压缩表](#compressed-probe-results) · [临时表](#index-probe-results) |
| 字段、DDL 和事务边界 | [成员和结构](#member-results) · [异常与确认](#contract-results) · [展开限制](#boundary-results) · [默认值](#ddl-default-results) |
| 消费与观测 | [换源与载荷](#handoff-results) · [命名](#interface-results) · [生命周期](#lifecycle-results) · [扩展事件](#extended-results) · [运行指标](#metrics-results) |
| 启动与切换 | [访问成本](#access-results) · [跳转](#seek-cost-results) · [架构](#refactor-results) · [v9](#v9-results) · [v8 直接续读](#direct-results) |
| 更早的实现 | [管理操作](#architecture-results) · [分块](#buffer-results) · [运行状态](#runtime-results) · [断线](#disconnect-results) · [断点](#checkpoint-results) · [文件头](#header-results) · [扫描](#scan-results) |
| 实测样本 | [字段与宽表](#field-results) · [早期启动耗时](#startup-samples) · [本地行解码和确认](#local-samples) |

## v11 断点与 v7 XA 载荷

`acc59ad` 之后的主键方案只保存真实主键。v10 断点和 v6 待决 XA 载荷不兼容，旧索引探测、逐表并发采集和自动唯一键定位均已退出当前验收。当前范围见 [历史结构与主键](../RFC.md#schema-contract)和[显式定位列](../RFC.md#locator)。

<a id="session-results"></a>

### 停止、确认和结构复用 · S396 至 S409

基于 `c6cd8e3` 的工作区，PHP 8.5.11、PHPUnit 10.5.67、zstd 0.19.1。两版 MySQL 分别使用独立的 Docker GTID 主备，覆盖受限订阅账号、gh-ost 和 pt-online-schema-change。恢复测试另建容器。

| 环境与套件 | 测试数 | 断言数 |
|---|---:|---:|
| MySQL 8.0.46 unit、integration、compatibility | 4,955 | 75,953 |
| MySQL 8.4.13 unit、integration、compatibility | 4,955 | 75,956 |
| Docker 恢复，两版合计 | 4 | 354 |

表内合计 **9,914 次测试执行，152,263 次断言**，全部通过，无跳过。两版重复运行相同用例。另以 TLS `verify_ca` 复跑主备切换，每版通过 2 项、258 次断言。[十万行构造流](../tests/Workload/RowStreamTest.php)通过 4 项、26 次断言，逐笔与每千笔确认得到相同终点。两项专项均未计入表内。

- S396 至 S400。[文件 I/O 测试](../tests/Unit/SubscriptionStopTest.php)在独立进程用 Fiber 控制停止时点，实际写入文件及 SQLite。XA COMMIT 和 ROLLBACK 均停在 438，重开后各交付一次并确认到 540。[内部事件测试](../tests/Unit/TransactionPayloadTest.php)使用未压缩的事务载荷构造相同的展开路径，停止后未触发下一事件的 45 字节上限。[TLS 重置与证书错误分类](../tests/Unit/SubscriptionRetryTest.php)使用驱动异常注入，实机 TLS 专项验证正常证书连接和主备切换。
- S401 至 S404。[真实主备](../tests/Integration/GtidFailoverTest.php)切换后的首组是 XA 终态，DURABLE 内已处理 1 笔、交付 1 行、连续失败为 0，确认位置等于处理位置。[回环复制流](../tests/Unit/SubscriptionRunnerTest.php)验证批量 100 时首组尚未提交，断线后按旧断点重放。[构造流](../tests/Unit/GtidRecoveryTest.php)验证轮转、缺失决策、到期刷新、地址别名和未注册监听器的计数。
- S405 至 S407。两版 [XA 实测](../tests/Integration/XaTest.php)均在准备后重建订阅，512 个单行块逐行核对值、顺序、来源 SQL，共用一个历史表对象。[双表交替](../tests/Unit/XaChunkTest.php)复用两个对象。[编号冲突与淘汰](../tests/Unit/EventCodecTest.php)及[匿名文件交错读取](../tests/Unit/EventBufferTest.php)使用构造数据。
- S408、S409。两版对照 MySQL 字典，并在 [DDL 后重开断点](../tests/Integration/SchemaDecoderTest.php)。首行八列依次为 `1, -3, 4, 9, 5, 4, 13, 1`，生成 INSERT 的参数仅含 `[1, -3, 4, 9]`。

<a id="source-notification-results"></a>

### 换源通知与分类计数 · S386 至 S395

基于 `aaa77be` 的工作区，PHP 8.5.11、PHPUnit 10.5.67、zstd 0.19.1。每版使用独立的 Docker GTID 主备，含受限订阅账号、gh-ost 和 pt-online-schema-change。恢复测试另建独立容器。

| 环境与套件 | 测试数 | 断言数 |
|---|---:|---:|
| MySQL 8.0.46 unit、integration、compatibility | 4,932 | 70,926 |
| MySQL 8.4.13 unit、integration、compatibility | 4,932 | 70,929 |
| Docker 恢复，两版合计 | 4 | 354 |

合计 **9,868 次测试执行，142,209 次断言**，全部通过，无跳过。两版重复执行相同用例，合计数不能作为独立场景数。另以 TLS `verify_ca` 运行主备专项，两版各通过 2 项、249 次断言，未重复计入表中。

- S386 至 S388。[主备实测](../tests/Integration/GtidFailoverTest.php)验证首次建点和同源恢复无通知，B 空闲时仅收到 ACTIVE。重新从 A 的断点订阅后依次观察到 ACTIVE、XA 终态、DURABLE、DDL、普通行，通知返回 false 不影响交付。[文件模式重连](../tests/Docker/RecoveryTest.php)两项计数都为 0。
- S389 至 S391、S394、S395。[回环协议测试](../tests/Unit/SubscriptionRunnerTest.php)在同一地址依次连接 B、B、C，回调依次记录 ACTIVE A → B、ACTIVE B → C、DURABLE A → C。运行中清除注册不影响本次重连。[构造流](../tests/Unit/GtidRecoveryTest.php)另测地址别名、VIP、更换后回到 A、连续换源和未注册时的计数。
- S392、S393。真实主备批量阈值 2，在第 6 行请求停止，尾刷后的 DURABLE 回调内读取新断点并抛出超时异常，重启只交付第 7 行。回环连接分别验证两种通知中的异常及停止。SQLite 触发器拒绝首次提交时没有 DURABLE 通知，XA 准备和空组到期均能触发通知。

<a id="source-state-results"></a>

### 订阅运行状态与换源计数 · S378 至 S385

代码提交 `aaa77be`，测试时工作区基于 `f74d302`，PHP 8.5.11、PHPUnit 10.5.67、zstd 0.19.1。每版使用独立的 Docker GTID 主备，含受限订阅账号、gh-ost 和 pt-online-schema-change。恢复测试另建独立容器。

| 环境与套件 | 测试数 | 断言数 |
|---|---:|---:|
| MySQL 8.0.46 unit、integration、compatibility | 4,925 | 70,302 |
| MySQL 8.4.13 unit、integration、compatibility | 4,925 | 70,305 |
| Docker 恢复，两版合计 | 4 | 326 |

合计 **9,854 次测试执行，140,933 次断言**，全部通过，无跳过。两版包含相同用例，合计数不能当作独立场景数。另以 TLS `verify_ca` 复跑主备专项，两版各通过 2 项、162 次断言，未重复计入表中。

- S378、S379。[主备专项](../tests/Integration/GtidFailoverTest.php)验证首次 AUTO 经 NEXT 在备用地址建点时重连 1 次、换源 0 次。B 只有心跳时，状态仍为 INITIALIZING，活动源为 B、已确认源为 A。首笔 XA 终态、DDL 和第三笔回调内保留的快照分别显示 0、1、1 次。重新订阅后从 0 次开始。
- S380 至 S384。[构造流及 SQLite 测试](../tests/Unit/GtidRecoveryTest.php)覆盖批量、同 UUID 换地址、同 VIP 换 UUID、首次提交失败、XA 准备、空组心跳刷新及停止尾刷。A → B 未落盘 → C 确认计 1 次。A → B → B → A 均已确认，中间不采样，最终计 2 次。
- S378、S381、S385。[回环测试](../tests/Unit/SubscriptionRunnerTest.php)检查握手、跳过落后节点和断线决策中的源信息。[容器恢复](../tests/Docker/RecoveryTest.php)在文件模式下核对断流、重连、重启和退出后的快照。

<a id="source-address-results"></a>

### 管理选址与断线地址 · S370 至 S377

代码提交 `f74d302`，测试时工作区基于 `361e0fb`，PHP 8.5.11、PHPUnit 10.5.67、zstd 0.19.1。每版使用独立的 Docker GTID 主备，含受限订阅账号、gh-ost 和 pt-online-schema-change。恢复测试另建独立容器。

| 环境与套件 | 测试数 | 断言数 |
|---|---:|---:|
| MySQL 8.0.46 unit、integration、compatibility | 4,917 | 70,062 |
| MySQL 8.4.13 unit、integration、compatibility | 4,917 | 70,065 |
| Docker 恢复，两版合计 | 4 | 214 |

以上共执行 **9,838 次测试，140,341 次断言**，全部通过，无跳过。两个版本重复执行相同用例，不能据此计算独立场景数。额外开启 TLS `verify_ca` 复跑主备专项，两版各通过 2 项、83 次断言，未重复计入表中。

- S370、S371、S374。[主备实测](../tests/Integration/GtidFailoverTest.php)在 A 不可达及 A、B 同时可达时均优先恢复到已确认的 B。读流未改变断点。刷新后依次跳到第 32、33 号行所在组之前，继续订阅得到 `amount=330` 和轮转后的 `40`。切回 A 后再将 B 配为主地址，指定 GTID 重置落在 B，随后以 A 为主地址直接重置落在 A。
- S372、S373。[回环协议测试](../tests/Unit/DirectResumeTest.php)验证地址不可达时直接失败、移除后同 UUID 可恢复、复制连接 UUID 改变时未发复制命令。真实主备移除 B 后，A 返回的 UUID 与断点不同，管理操作报 `SERVER_CHANGED`。
- S375 至 S377。真实主备在 B 仅收到心跳或回调失败后仍能从 A 恢复。[订阅测试](../tests/Unit/SubscriptionRunnerTest.php)模拟 B 已交付但未确认时断线，以及跳过落后节点后的 A、C、C 三次失败。[存储故障测试](../tests/Unit/GtidRecoveryTest.php)验证换源首次提交失败后保留旧断点。[容器恢复](../tests/Docker/RecoveryTest.php)核对建连、复制流断开和 MySQL 重启时的故障地址及待决 XA 恢复。

<a id="evolution-results"></a>

### 结构演进与订阅边界 · S359 至 S369

代码提交 `726e741`，测试时工作区基于 `e16720f`。两版环境、恢复与组复制合计 **9,828 次测试执行，139,913 次断言**。两个版本运行了重复用例，合计数不能用作独立用例数或 S 系列得分。专项负载未纳入这组合计，完成度见[规模与故障](../RFC.md#workload-evidence)。

PHP 8.5.11、PHPUnit 10.5.67、zstd 0.19.1。两版各用一对隔离的 Docker GTID 主备执行 unit、integration、compatibility，含受限订阅账号、gh-ost 和 pt-online-schema-change。恢复和三节点单主组复制另建独立容器。下表各项均通过，无跳过。

| 环境与套件 | 测试数 | 断言数 |
|---|---:|---:|
| MySQL 8.0.46 unit、integration、compatibility | 4,911 | 69,835 |
| MySQL 8.4.13 unit、integration、compatibility | 4,911 | 69,838 |
| [Docker 恢复](../tests/Docker/RecoveryTest.php) 两版合计 | 4 | 206 |
| [三节点组复制](../tests/Docker/GroupReplicationTest.php) 两版合计 | 2 | 34 |

- S359、S360。[字符集转换](../tests/Integration/SchemaDecoderTest.php)在非严格模式下逐表确认 DDL，重开后读回 16,383 和 16,384 个四字节字符。断点类型分别为 varchar(16383) 和 mediumtext。[真实历史](../tests/Integration/HistoryTest.php)验证已存在子表的可选建表仍交付，下一行保持旧列。实际新增约束的拒绝见[级联单测](../tests/Unit/RollbackTest.php)。
- S361 至 S363。[两个 SQLite 连接](../tests/Unit/CheckpointStoreTest.php)在检查存在性后插入 clear，旧快照仍能读取原分支，新查询为空。[订阅重试](../tests/Unit/SubscriptionRetryTest.php)以构造流精确交错停止和读包异常，核对真实文件头与心跳的计量。Docker 恢复测试另覆盖断开、重连、重启和待决 XA。
- S364 至 S366。[合并确认](../tests/Unit/CheckpointBatchTest.php)和[跳转](../tests/Unit/SeekTest.php)用 SQLite 触发器禁止结构写入，并检查工作库是否创建结构表。真实订阅 ADD INDEX、跳转跨越 RENAME INDEX 后，DROP INDEX 和 ADD COLUMN FIRST 的混合语句正常演进，重启首行为 amount=12、id=1、n=9。未执行大规模吞吐测量。
- S367、S368。[换源](../tests/Unit/GtidRecoveryTest.php)分别核对失败次数、已处理位置和落盘位置。[视图组](../tests/Unit/ViewChangeTest.php)覆盖重复、夹杂、截断和心跳。三节点集群采集期间成员重加入，8.0.46 实际收到 1 个 VIEW_CHANGE，8.4.13 收到 0 个。两版均检查行交付、GTID、确认位置和并发 DDL 拒绝。
- S369。[载荷测试](../tests/Unit/TransactionPayloadTest.php)用取下一事件即失败的迭代器验证普通、匿名、标签组头提前拒绝。双版本实际跳到含 8,192 字节文本的目标组之前，1,024 字节限额在正式订阅时按声明拒绝。调整至声明长度后完整交付，报告的物理跨度与声明一致。

<a id="position-results"></a>

### 空间回放、轻量读取和物理边界

基于 `1ac304b` 的工作区，PHP 8.5.11、PHPUnit 10.5.67、zstd 0.19.1。每个版本使用一对独立的 Docker GTID 主备。运行 `unit,integration,compatibility`，含真实 gh-ost 与 pt-online-schema-change。两个版本都未跳过用例。

| MySQL | 测试数 | 断言数 | 结果 |
|---|---:|---:|---|
| 8.0.46 | 4,876 | 69,497 | 通过 |
| 8.4.13 | 4,876 | 69,500 | 通过 |

- S351、S352。[回放测试](../tests/Integration/SubscribeTest.php)设置 1 字节事务缓存阈值，实际接收三笔事务，分别按预处理和纯文本正反向执行，每步比较空间列完整字节。目标列拒绝错误 SRID 和错误几何类型，错误码分别为 3643 和 1416。[SQL 单测](../tests/Unit/SqlTest.php)验证显式空间定位被拒绝。
- S353、S354。[SQLite](../tests/Unit/CheckpointStoreTest.php)对照未提交写入、清空、损坏结构与存储错误。[批量确认](../tests/Integration/SubscribeTest.php)中子进程停在第五笔回调，父进程读到第三笔，强杀后仅重放第四、五笔。[换源](../tests/Integration/GtidFailoverTest.php)中首笔回调仍见旧源，提交后新源位置与完整断点一致。
- S355 至 S358。[源位置](../tests/Integration/HistoryTest.php)通过真实 MySQL 连接查询模拟状态列。另用 [GTID 组长](../tests/Unit/GtidRecoveryTest.php)、[文件请求与扫描](../tests/Unit/BinlogScannerTest.php)、[事件连续性](../tests/Unit/ContinuityTest.php)及[时间倒序](../tests/Unit/TransactionMetadataTest.php)离线验证。没有写出超过 4 GiB 的实际 binlog，也未执行第 5 节的规模和故障矩阵。

**本机读取采样**　复用 [GtidRecoveryTest](../tests/Unit/GtidRecoveryTest.php) 的单列 INT 定义，按文件模式建临时 SQLite 断点。每档各调用 13 次，交替顺序，完整读取后提取 BinlogPosition，与轻量结果逐次核对。下表为中位数。未模拟并发写入和复杂表结构，不作为性能承诺。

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

- [字段与主键](../tests/Integration/SchemaMysqlTest.php)逐步对照 MySQL 字典。两个版本各独立运行 1,524 项，47,179 次断言通过。保留全部 Canal 和 Maxwell 输入，离线测试从既有样本提取列、主键和表属性。1 条重复二级索引名及 2 条引用不存在的二级索引列的样本改验结构，不再断言由解析器判断 SQL 合法性。按原统计口径 4,507 个上游步骤中应用 4,403 个，预期拒绝 104 个。
- [初始化与恢复](../tests/Integration/BootstrapTest.php)对照自动和显式同名索引，核对 S343 的真实键名、DDL 原文、行镜像及默认拒绝。另测 GIPK 隐藏、联合主键、只有唯一键的表、复制账号重连及低权限采集。测试连接为核对结果使用的 SHOW INDEX 和 SHOW CREATE 不计入组件采集。
- S348 另用独立脚本先创建无主键的非空唯一键表、通用表空间表和压缩表，再打开全局 `sql_require_primary_key`。仅授予订阅库 SELECT 和两项复制权限的新连接确认设置生效。两版初始化、重置、刷新、重开均得到预期列和空主键。测试后恢复设置并清理表空间。
- [定位单测](../tests/Unit/SqlTest.php)验证同一事件切换定位列、显式优先、缺列和 NULL 拒绝、前缀主键及逆向新值。[双版本 SQL 回放](../tests/Integration/SubscribeTest.php)以不同租户同一业务键为对照，覆盖六种文本排序规则及高位 SET 的预处理和纯文本执行。[DDL 重试](../tests/Unit/DdlDeliveryTest.php)验证纯二级索引变更仍交付并确认。[XA 恢复](../tests/Integration/XaTest.php)验证混合 ALTER 后旧事务文件的逆向定位仍用 id，新事件按 a、b 定位。
- 断点 v10 和 XA v6 的拒绝分别见 [CheckpointStoreTest](../tests/Unit/CheckpointStoreTest.php) 和 [XaTest](../tests/Unit/XaTest.php)。没有测试旧格式迁移。

**V05 字典读取采样**　[SnapshotTest](../tests/Workload/SnapshotTest.php) 每表两个 INT 列、一个主键和一个普通索引。两版各 1 项、6,109 次断言通过。每档仅计一次字典读取，耗时为单次样本，不作为性能阈值。

| MySQL | 100 张表 | 1,000 张表 | 5,000 张表 | 每档字典查询数 |
|---|---:|---:|---:|---:|
| 8.0.46 | 8.0 ms | 40.6 ms | 157.4 ms | 3 |
| 8.4.13 | 8.6 ms | 29.7 ms | 448.6 ms | 3 |

计时不含建表、清理、连接建立、日志核验及 SQLite 发布。首次清理 5,000 张表超过驱动默认 15 秒，单独延长测试 DROP DATABASE 的超时后复跑通过。未执行 V05 的持续写入及窗口内 DDL、轮转注入。

## 旧版主键、二级索引与权限探测

<a id="key-part-results"></a>

### v10 定位、索引成员和 GIPK 验证

[S330 至 S342](../RFC.md#key-parts)。PHP 8.5.11、PHPUnit 10.5.67。每个版本使用独立 Docker 主从实例。加载 zstd 0.19.1 运行 unit、integration、compatibility 三个套件，均无失败或跳过。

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

- S322、S323。[IndexResolverTest](https://github.com/easy-swoole/mysql-cdc/blob/acc59ad97cba81546e8d50d838eef233ceed854d/tests/Unit/Schema/IndexResolverTest.php) 和 [BootstrapTest](../tests/Integration/BootstrapTest.php) 对比改名、同名、只改大小写及同条 ALTER 两种子句顺序。重开 SQLite 后对照 SHOW INDEX，并执行 DROP KEY 验证被改名的键仍可删除。
- S324 至 S327。两版都验证了同名重建前后 SHOW CREATE 相同，重新探测后索引来源改变。原表更名和无关表候选均按全库规则处理。[XaTest](../tests/Integration/XaTest.php) 验证拒绝刷新后断点与待决 XA 保持不变，恢复后可以复用已淘汰的索引名并交付原 XA。
- S328、S329。独立消费账号仅授两项复制权限。文件和 GTID 模式下分别中断此账号的复制连接，重连后交付列名 parent_id 和 b，值为 1 和 9。已有压缩表及新建压缩表均只保留 ab。外键列重命名与新增覆盖键分别执行，两版源库在本用例中均拒绝合并为单条 ALTER。
- 另运行 [RecoveryTest::testLiveReconnect](../tests/Docker/RecoveryTest.php)，两版共 2 项、154 个断言通过，覆盖中断、批量位点重放、断线期间改列名和带待决 XA 的实例重启。

<a id="compressed-probe-results"></a>

### 压缩表探测与最小权限验证

基于 5101fa3 的工作区，使用 PHP 8.5.11、PHPUnit 10.5.67。未加载 ext-zstd 时通过 3,154 项单元测试、18,770 个断言。加载 ext-zstd 0.19.1 后在两套隔离的 Docker GTID 主备执行单元、集成及兼容性套件，含 gh-ost 和 pt-online-schema-change，均无跳过。

| MySQL | binlog_row_metadata | 测试数 | 断言 | 结果 |
|---|---|---:|---:|---|
| 8.0.46 | MINIMAL | 4,857 | 68,853 | 通过 |
| 8.4.13 | FULL | 4,857 | 68,856 | 通过 |

- [BootstrapTest](../tests/Integration/BootstrapTest.php) 对比严格模式开启和关闭的采集结果，检查会话和全局原值、源表定义、数据及日志状态。重开 SQLite 后订阅五条新增覆盖索引的 ALTER，只有显式同名组保留原索引。
- 使用独立测试账号验证权限边界。只读表、复制和临时表权限可探测普通表。严格模式下压缩表触发 1227，reset 保留原断点，首次初始化无断点。关闭探测可完成字典采集。加授 SESSION_VARIABLES_ADMIN 后重新开启探测，syncSchema 正确识别外键隐式索引。
- [ImplicitIndexDetectorTest](https://github.com/easy-swoole/mysql-cdc/blob/acc59ad97cba81546e8d50d838eef233ceed854d/tests/Unit/ImplicitIndexDetectorTest.php) 核对重试成功的 9 条 SQL，注入读取、设置、重建、恢复、ALTER 和清理故障。只有首次建副本的 3500 进入兼容流程，后续失败不重复建表，保留首个未解决的异常。

<a id="index-probe-results"></a>

### 临时表探测验证

基于 ac2ee3c 的工作区。PHP 8.5.11、PHPUnit 10.5.67。未加载 ext-zstd 时通过 3,145 项单元测试、18,744 个断言。加载 ext-zstd 0.19.1 后，使用两套独立的 Docker GTID 主备执行单元、集成和兼容性套件，均无跳过。

| MySQL | binlog_row_metadata | 测试数 | 断言 | 结果 |
|---|---|---:|---:|---|
| 8.0.46 | MINIMAL | 4,847 | 68,800 | 通过 |
| 8.4.13 | FULL | 4,847 | 68,803 | 通过 |

- [采集与回放](../tests/Integration/BootstrapTest.php) 验证了 S309 的四种建表路径。开启探测并重开 SQLite 后，新增覆盖索引只在显式组保留原索引。32 张表串行和并发快照完全一致，探测前后源表定义、行、GTID 集合及文件位点均相同。继续订阅，覆盖 fx 和 fzy 后复用 fx，最终索引与 SHOW INDEX 一致。
- [失败与恢复](../tests/Integration/XaTest.php) 验证受限账号可直接续读。缺少临时表权限时 syncSchema 和 reset 均失败，断点和待决 XA 不变，随后收到 XA COMMIT 可正常交付。当时尚未实现压缩表重试，压缩表首次探测失败未写入断点。当时的 S317 至 S321 已退役。现行规则见 [S328、S329](../RFC.md#probe-privileges)。
- [单元测试](https://github.com/easy-swoole/mysql-cdc/blob/acc59ad97cba81546e8d50d838eef233ceed854d/tests/Unit/ImplicitIndexDetectorTest.php) 覆盖候选筛选、转义、去重、分批、索引清单不一致及清理失败。另在两版 MySQL 为仅有复制和读表权限的账号加授库级 CREATE TEMPORARY TABLES，实测 32 个显式索引和 1 个隐式外键索引分两批探测，快照保留全部 33 个索引，仅标记 generated_fk。

## 字段、结构与事务边界

<a id="member-results"></a>

### 成员、结构与 SQL 验证

基于 57d404f 的本轮工作区。PHP 8.5.11、PHPUnit 10.5.67。无 ext-zstd 的单元测试通过 3,132 项、18,704 个断言。加载 ext-zstd 0.19.1 后，在两套隔离的 Docker 主从上执行单元、集成与兼容性套件，含 gh-ost 1.1.11、pt-online-schema-change 3.7.2。两套均无跳过。

| MySQL | binlog_row_metadata | 测试数 | 断言 | 结果 |
|---|---|---:|---:|---|
| 8.0.46 | MINIMAL | 4,831 | 68,713 | 全部通过 |
| 8.4.13 | FULL | 4,831 | 68,716 | 全部通过 |

- S302、S303。[成员原值](../tests/Unit/MemberValueTest.php)覆盖稀疏镜像、空成员、ENUM 0、64 位位图、局部更新事件和跨块 XA 恢复。[实机回放](../tests/Integration/SubscribeTest.php)把缓存阈值降为 1 字节，写入 n=10、s=0、e=2，再更新为 11、1、1。两侧 s 都展示为空串。依次执行逆向和正向 SQL，两版 MySQL 读回的 n、s+0、e+0 分别为 (10,0,2) 和 (11,1,1)。
- S304 至 S306。[布局校验](../tests/Unit/RowDecoderTest.php)覆盖两套独立序号和清单边界。[订阅重试](../tests/Unit/SubscriptionSessionTest.php)中字符集冲突、宽度冲突都拒绝确认，纠正后收到原字节 E9。[回滚用例](../tests/Unit/RollbackTest.php)对三个完整流入口重放同一异常序列。
- S307、S308。[SQL 用例](../tests/Unit/SqlTest.php)检查换键、历史版本、释放和参数顺序。本地另以同一事件预热一次，每轮生成 5,000 条单主键 DELETE，取 5 轮中位数。8、128、512 列在 57d404f 分别为 7.32、50.53、193.87 ms，本轮为 3.35、3.41、3.44 ms。仅测 SQL 生成，不含事件解码、网络、数据库执行或结构首次构建。
- S309。[外键索引实测](../tests/Integration/BootstrapTest.php)在两版 InnoDB 上得到下表结果。四张表起初各有索引 k(a)，随后新增 ab(a,b)。表名、约束名和索引名统一后，前两种 SHOW CREATE 结果相同。

| 起始建表方式 | MySQL 新增 ab 后 | 连续解析与已知来源的 SQLite 重开 | 从现存字典初始化再解析 ALTER |
|---|---|---|---|
| 外键自动建立 k | ab | ab | ab、k |
| 显式创建与约束同名的 k | ab、k | ab、k | ab、k |
| LIKE 复制第一张表 | ab | ab | ab、k |
| 自动建索引后先删除外键 | ab | ab | ab、k |

后三列出现差异的根因是仅凭标准字典无法判定 k 的来源。默认关闭探测时仍适用，开启后的行为见 [S310 至 S316](../RFC.md#index-probe-cases)。多保留的普通索引不会被选作唯一定位键，但后续同名建索引可能触发重复索引错误。此项记录实测边界，未承诺从字典还原隐式来源。

<a id="contract-results"></a>

### 名称、异常与确认验证

以 d32ebcf 为基线。PHP 8.5.11、PHPUnit 10.5.67，未加载 ext-zstd 时通过 3,103 项单元测试和 18,590 个断言。加载 ext-zstd 0.19.1，使用 gh-ost 1.1.11、pt-online-schema-change 3.7.2 和两套隔离的 Docker 主从实例执行默认套件，均无跳过。

| MySQL | 单元、集成和兼容性测试总数 | 断言 | 结果 |
|---|---:|---:|---|
| 8.0.46 | 4,800 | 68,564 | 全部通过 |
| 8.4.13 | 4,800 | 68,567 | 全部通过 |

- S292、S293。[独立结构用例](../tests/Unit/Schema/SchemaRepositoryTest.php)比较显式名称、会话默认名称和数字编号。两版 MySQL 另以 UTF8_GENERAL_CI 建库，核对真实字典和重载快照演进结果。初始库、表、列均为 utf8mb3_general_ci。表转换为 utf8mb4 后，TEXT 扩为 MEDIUMTEXT，VARCHAR(8) 长度不变，库默认值不变。
- S294 至 S298。[普通事务和 XA](../tests/Unit/TransactionBoundaryTest.php)、[载荷](../tests/Unit/TransactionPayloadTest.php)及[快照窗口](../tests/Unit/BinlogScannerTest.php)使用构造报文验证异常类型、位置、断点及错误顺序。真实压缩组的超限、恢复和 XA 由[历史回放](../tests/Integration/HistoryTest.php)验证。
- S299 至 S301。[批量确认](../tests/Unit/CheckpointBatchTest.php)用 SQLite 触发器记录实际写入。第三笔失败后重放，交付次序为 1、2、3、1、2、3，成功批次仅提交一次 P3。另测 DDL 和心跳提前提交。[断线恢复](../tests/Docker/RecoveryTest.php) 4 项、206 个断言和[十万行负载](../tests/Workload/RowStreamTest.php) 4 项、26 个断言均通过。
- 另在两版 MySQL 各运行[列重排与轮转恢复](../tests/Workload/ReplayTest.php)及[四种扫描模式对照](../tests/Workload/ScanTest.php)，各通过 2 项、26,504 个断言。回放 10,000 行，5,000 行处重启、改列序并跨文件续读。四种模式分别扫描同一段 4,352 个物理事件，共 33,743,104 字节。
- [空闲换源](../tests/Integration/GtidFailoverTest.php)首轮发现两个副本各有 6 个独立初始化 GTID，其中包含测试库建库语句。重建隔离拓扑并核对主备集合相等后，保留原有零交付断言，新增集合前置检查并复跑完整套件。

<a id="boundary-results"></a>

### 排序规则、事务边界和展开限制验证

以 b64b906 为基线。PHP 8.5.11、PHPUnit 10.5.67，临时加载 ext-zstd 0.19.1，在两套隔离的 Docker 主从环境执行默认套件，包含 gh-ost 1.1.11 和 pt-online-schema-change 3.7.2。两版均无跳过。

| MySQL | 单元、集成和兼容性测试总数 | 断言 | 结果 |
|---|---:|---:|---|
| 8.0.46 | 4,785 | 68,102 | 全部通过 |
| 8.4.13 | 4,785 | 68,105 | 全部通过 |

随后补齐未知编号、跨文件和提前停止的单元用例，复跑单元套件。未加载 ext-zstd 时 3,093 项、18,140 个断言通过，加载后 3,093 项、18,169 个断言通过。另行执行[断线和恢复](../tests/Docker/RecoveryTest.php) 4 项、206 个断言和[十万行负载](../tests/Workload/RowStreamTest.php) 4 项、26 个断言，均通过。

- S280、S281。[重建库实测](../tests/Integration/SubscribeTest.php)逐项对照两版各 286 个排序规则，重开 SQLite 后断言文本主键 DELETE 使用 utf8mb4_general_ci。[未知编号](../tests/Unit/SubscriptionSessionTest.php)在必须用到默认值时停止且不推进位点。
- S282 至 S287。[边界用例](../tests/Unit/TransactionBoundaryTest.php)对照订阅、跳转、只读行和结构扫描，覆盖同一段普通及载荷内的错误事件。实际 128 字节的组分别声明 127、129 和 128，前两次没有回调，第三次只交付一次。
- S288 至 S291。[载荷用例](../tests/Unit/TransactionPayloadTest.php)检查声明值、跨块累计、末块和过滤。[压缩事务实测](../tests/Integration/HistoryTest.php)插入 300,000 字节文本，分别将单事件或累计上限设为 65,536。读取、订阅和跳转均保留原断点。放宽到 400,000 后读回完整原文，再收到下一笔。

<a id="ddl-default-results"></a>

### 语句默认值与消费入口验证

以 e24066c 为修改基线。PHP 8.5.11、PHPUnit 10.5.67，未加载 ext-zstd 时单元测试 3,070 项、17,943 个断言通过。临时加载 ext-zstd 0.19.1，使用 gh-ost 1.1.11 和 pt-online-schema-change 3.7.2，在两套隔离 Docker 主从环境执行默认套件，均无跳过。

| MySQL | 单元、集成和兼容性测试总数 | 断言 | 结果 |
|---|---:|---:|---|
| 8.0.46 | 4,765 | 67,576 | 全部通过 |
| 8.4.13 | 4,765 | 67,579 | 全部通过 |

另跑[双版本断线与重启恢复](../tests/Docker/RecoveryTest.php)共 4 项、206 个断言，以及[本地十万行回放](../tests/Workload/RowStreamTest.php)共 4 项、26 个断言，均通过。十万笔独立事务逐笔确认与每千笔确认，SQLite 位点分别更新 100,000 和 100 次，最终位点一致。

- S270 至 S274。[独立结构回放](../tests/Unit/Schema/SchemaRepositoryTest.php)区分未写 DEFAULT、常量和表达式。[双连接实测](../tests/Integration/SubscribeTest.php)用两个会话轮流执行 8 条建表和改表语句，每次确认后重读 SQLite，与同一位点的 syncSchema() 采集结果比较列和排序规则。另从 DDL 断点重新订阅，逆向、正向各更新一行，时间戳保持 2020-01-02 03:04:05.123。
- S275 至 S277。[数字列名](../tests/Unit/SqlTest.php)核对正反向 DML 的严格类型。[换源](../tests/Integration/GtidFailoverTest.php)覆盖待决 XA 和首次回调异常，[位置跳转](../tests/Integration/HistoryTest.php)验证工作库演进与恢复。
- S278、S279。[事件格式](../tests/Unit/EventTest.php)覆盖四种解码模式和两种校验设置。[内部事件](../tests/Unit/TransactionPayloadTest.php)拒绝空 XID。[物理定位与结构扫描](../tests/Unit/BinlogScannerTest.php)使用同一组事件验证两种模式的职责边界。

## 订阅、事件扩展与运行指标

<a id="handoff-results"></a>

### 换源进度、载荷校验与单事件限额

以 39d1c1d 为修改基线，PHP 8.5.11、PHPUnit 10.5.67。未加载 ext-zstd 时，单元测试 3,057 项、17,867 个断言通过。临时加载 ext-zstd 0.19.1 后，默认套件共 4,750 项、67,432 个断言通过，无跳过。包含单元测试 3,057 项、MySQL 8.4.13 集成测试 1,682 项和兼容性测试 11 项。另跑 [Docker 恢复](../tests/Docker/RecoveryTest.php)，MySQL 8.0 和 8.4 共 4 项、206 个断言通过。

- S260 至 S262。[换源回放](../tests/Unit/GtidRecoveryTest.php)覆盖首组前轮转、连续断开、候选耗尽及空组、XA 处理。[主备实测](../tests/Integration/GtidFailoverTest.php)核对候选空闲心跳、待决 XA、历史列名和首次回调失败后的断点。
- S263 至 S267。[载荷回放](../tests/Unit/TransactionPayloadTest.php)分别构造缺少展开长度、空尾块、跨块头、异常终态和组长冲突。[真实压缩行](../tests/Integration/HistoryTest.php)写入 300,000 字节的重复字符。上限 65,536 时只读行流、订阅和文件跳转均停止且保留断点。改为 400,000 后重开，依次收到原行和下一组标记行。
- S268、S269。[JSON 差异](../tests/Unit/PartialJsonTest.php)核对数组位置规则。[模拟复制连接](../tests/Unit/SubscriptionRunnerTest.php)按 8.0.25、8.0.26 和 8.4.0 返回版本并核对查询及会话变量。版本切换点使用模拟报文验证。在线改表使用 gh-ost 1.1.11 和 pt-online-schema-change 3.7.2。

<a id="interface-results"></a>

### 接口目录与命名验证

[S226](../RFC.md#access-cases) 接口迁移后，独立 PHP 进程按 PSR-4 加载 src 下全部 173 个类型，核对声明名称和实际路径。10 个事件体实现 EventDataInterface，9 个语句类实现 DdlStatementInterface。[日志回放](../tests/Unit/BinlogStreamTest.php)和 [DDL 解析](../tests/Unit/Schema/DdlParserTest.php)新增接口断言。完整单元测试通过 3,025 项，共 17,520 个断言。

<a id="lifecycle-results"></a>

### 消费生命周期与 XA v4 验证

基于 22462a1 的重构工作区，PHP 8.5.11、PHPUnit 10.5.67。运行 `vendor/bin/phpunit --testsuite unit`，3,025 项通过，17,505 个断言。未加载 ext-zstd，覆盖原样载荷、缺少扩展和超限优先级。本轮未运行 Docker、真实 ZSTD 解压或大规模故障验证。下方以往版本的实机结果不计入本次重构。

- S248 至 S251、S259。[连续性](../tests/Unit/ContinuityTest.php)、[压缩组](../tests/Unit/TransactionPayloadTest.php)、[事件缓存](../tests/Unit/EventBufferTest.php)和[批次确认](../tests/Unit/CheckpointBatchTest.php)核对文件头、限额、释放和停止顺序。另在本地串行回放 1 字节、4 MiB、1 字节 MEDIUMBLOB，文件阈值 1 字节，回调读取字段后不保留集合。每次 XID 后请求下一事件时 `memory_get_usage()` 均为 4,605,832 字节。绝对值仅作本次采样记录。
- S252 至 S255。[语句上下文](../tests/Unit/StatementContextTest.php)覆盖跨块、过滤末行、倒序及中途转文件。[XA 分块](../tests/Unit/XaChunkTest.php)和[报文](../tests/Unit/XaTest.php)核对错误、版本和删除时机。
- S256 至 S258。[事务元数据](../tests/Unit/TransactionMetadataTest.php)验证准备段与终态使用不同 GTID 和提交时间。[XA 分块](../tests/Unit/XaChunkTest.php)核对授权缺失和空分支。[局部 JSON](../tests/Unit/PartialJsonTest.php)逐行交替差异列、完整文档与两种 null。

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

- [表匹配](../tests/Unit/TableFilterTest.php)与[组边界](../tests/Unit/BinlogScannerTest.php)验证精确和正则组合、错误、匿名及普通组、组内位置、截断和目标复核。[真实日志](../tests/Integration/HistoryTest.php)验证跳过改列与 XA 准备、跨文件恢复及失败时原状态不变。
- [压缩载荷](../tests/Unit/TransactionPayloadTest.php)和[JSON 差异](../tests/Unit/PartialJsonTest.php)覆盖按块重组、错误帧、数组路径、空容器和稀疏列。实机压缩组含两行，物理计数 2，确认位置等于外层事件末尾。局部更新与压缩联合测试中，逆向参数保留 `123.450`，MySQL 执行后返回 `123.45`。MINIMAL 缺少旧文档时抛错且断点不动。
- 两个版本各含 11 项兼容性测试，314 个断言。6 种列字符集、非 UTF-8 客户端改非 ASCII 列名明确停止、两种影子表过滤场景、gh-ost 1.1.11 和 pt-online-schema-change 3.7.2 实际执行加列。核对标记行、列序、类型、字符集、排序规则、可空性及主键。覆盖范围限于这些输入，未自动识别工具或隐去其变更。
- 另在 MySQL 8.0.46 关闭 GTID、关闭校验码、使用 FULL 元数据、全局开启压缩和 PARTIAL_JSON，运行[扩展事件筛选](../RFC.md#compatibility-cli)。5 项通过，45 个断言。要求开启 GTID 的 1 项跳过，已在两套 GTID 环境通过。此轮不含第六批规模、长稳或专项故障注入。

<a id="metrics-results"></a>

### 事务元数据、延迟和订阅计数验证

基于 3d28910 的工作区，PHP 8.5.11、PHPUnit 10.5.67。执行 `php vendor/bin/phpunit --no-progress --testsuite unit`，通过 2,977 项测试、17,170 个断言。本轮使用构造事件、已有报文和本地模拟复制连接，未重新运行 Docker 集成测试。

| 场景 | 验证内容 |
|---|---|
| S227 至 S230 | [事务元数据](../tests/Unit/TransactionMetadataTest.php)覆盖单时间、双时间、匿名和带标签组头、截断、时钟偏差和缺失时间。[XA 报文](../tests/Unit/XaTest.php)及[分块恢复](../tests/Unit/XaChunkTest.php)核对终态时间、物理字节和文件缓存计数 |
| S231 | [复制事件](../tests/Unit/SubscriptionRetryTest.php)核对心跳、轮转和文件头。[GTID 换源](../tests/Unit/GtidRecoveryTest.php)核对首个组头只计一次 |
| S232 至 S235 | [批量确认](../tests/Unit/CheckpointBatchTest.php)核对回调、行数、处理进度和写入失败边界。[断线恢复](../tests/Unit/DirectResumeTest.php)核对重放累计和退出重置。[分块恢复](../tests/Unit/XaChunkTest.php)核对读取快照不会延长文件集合生命周期 |

## 访问成本、换源和直接续读

<a id="access-results"></a>

### 访问成本、消费模式与模块分工验证

基于 a02d991 的工作区，PHP 8.5.11、PHPUnit 10.5.67。每个版本在独立 Docker 主备环境验证 GTID 切换和受限账号 2 项，再执行其余 1,673 项。下表按版本合计。

| 套件 | 通过项数 | 断言数 |
|---|---:|---:|
| 单元测试 | 2,966 | 17,000 |
| MySQL 8.0.46 集成测试 | 1,675 | 49,149 |
| MySQL 8.4.13 集成测试 | 1,675 | 49,152 |
| [Docker 断线、重启及强杀恢复](../tests/Docker/RecoveryTest.php) | 4 | 206 |

- S219、S220。[文件缓存测试](../tests/Unit/EventBufferTest.php)使用三种阈值。另在每次读入新块后破坏刚读过的载荷，连续正序、倒序仍可读完，跳回已淘汰块时校验失败。回调中截断文件后，下标和迭代两条路径都保留旧断点。
- S221 至 S223。[标识转换](../tests/Unit/GtidRecoveryTest.php)验证相同 UUID 和序号的有标签与无标签组独立。[跳转测试](../tests/Unit/SeekTest.php)验证改列、重用 XID、发布前后终止新分支及重开后交付。[XA 分块](../tests/Unit/XaChunkTest.php)覆盖两种消费目的下的损坏与缺列优先级。
- S224 至 S226。独立进程按 PSR-4 加载 src 下 165 个类型，检查 Binlog 对 Runtime、Storage 和本组件 Protocol 的直接依赖为零。[回环连接](../tests/Unit/DirectResumeTest.php)保留查询对象，核对正常返回和操作抛异常后主连接与工作连接均关闭，主连接阶段只登记一次。身份不符与建连故障分别见[字典测试](../tests/Unit/SchemaSnapshotReaderTest.php)、[重连测试](../tests/Unit/SubscriptionRetryTest.php)。本轮没有单独运行三节点组复制或满盘压力测试。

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
| [Docker 断线及强杀恢复](../tests/Docker/RecoveryTest.php) | 4 | 206 |

- S210 至 S212。[有限扫描](../tests/Unit/BinlogScannerTest.php)以两个文件的偏移 300 验证前缀截取，目标组结束于 450，未预读下一事件。[重置范围](../tests/Unit/GtidRecoveryTest.php)用 5,000 张表和 10,000 个离散区间的样本检查外库及本库 DDL。范围判断直接使用库上下文，未做内存或吞吐量基准测试。
- S213 至 S216。[工作库](../tests/Unit/SeekTest.php)禁止改写正式结构表仍可发布 A:1-1003，另验首条 DDL 失败回滚与删除最后一张表。[分块恢复](../tests/Unit/XaChunkTest.php)在不可创建事件文件的目录下验证跳转提交、回滚和缺块中止。[事务限额](../tests/Unit/TransactionLimitTest.php)覆盖继承分支超限。[真实 XA 跳转](../tests/Integration/XaTest.php)核对缺失授权、准备段、目标 GTID 和集合。
- S217、S218。[重连测试](../tests/Unit/SubscriptionRetryTest.php)验证同码故障按连接来源区分，回调内处理位置 661、落盘位置 500，等待重连时均为 500。两版 Docker 均验证了[主备切换](../tests/Integration/GtidFailoverTest.php)与正常订阅中断恢复。

本轮未重跑三节点组复制和专项负载测试，跳转发布瞬间的真实强杀仍按后续故障计划验证。

<a id="refactor-results"></a>

### 四批重构验证

PHP 8.5.11、PHPUnit 10.5.67，沿用 v9。每个 MySQL 版本的集成测试分两次执行，先运行两节点换源和受限账号用例，再单独运行其余 1,673 项。下表按版本合计。

| 套件 | 通过项数 | 断言数 |
|---|---:|---:|
| 单元测试 | 2,938 | 16,709 |
| MySQL 8.0.46 集成测试 | 1,675 | 49,149 |
| MySQL 8.4.13 集成测试 | 1,675 | 49,152 |
| [Docker 断线及强杀恢复](../tests/Docker/RecoveryTest.php) | 4 | 206 |

- S198 至 S200。[换源回放](../tests/Unit/GtidRecoveryTest.php)以 5,000 张表和 10,000 个离散区间验证对象复用与工作副本隔离。3 笔一批只写一次。同文件同偏移、旧 UUID 错误时，整笔 DDL 回滚。
- S201 至 S203。[同源恢复](../tests/Unit/DirectResumeTest.php)、[窗口验证](../tests/Unit/BinlogScannerTest.php)和[结构刷新](../tests/Unit/SeekTest.php)分别检查起点、外库 DDL 所在区间和历史 XA 列名。两版 MySQL 均通过[受限账号建点及主备接续](../tests/Integration/GtidFailoverTest.php)。
- S204 至 S206。[本机回环协议测试](../tests/Unit/SubscriptionRunnerTest.php)验证在 B 的资格查询期间停止不会联系 C，继续时只有合格的 C 收到复制请求。[轮转验证](../tests/Unit/GtidRecoveryTest.php)拒绝重复真实轮转和错配模拟轮转。三候选顺序使用模拟报文，真实主备测试使用两个节点。
- S207 至 S209。[工作库发布](../tests/Unit/SeekTest.php)和[分块恢复](../tests/Unit/XaChunkTest.php)验证失败回滚、同名 XID 重用、部分镜像与损坏块的报错顺序，以及中途从内存转入文件的事件内容和顺序。

本轮未重跑三节点组复制和大规模负载测试。表数量和区间数量来自构造样本，不代表吞吐量测试结果。

<a id="v9-results"></a>

### v9 工作区验证

PHP 8.5.11、PHPUnit 10.5.67。各套件独立统计，集成测试使用隔离的本机 Docker 实例。

| 套件 | 通过项数 | 断言数 |
|---|---:|---:|
| 单元测试 | 2,927 | 16,547 |
| MySQL 8.0.46 集成测试 | 1,675 | 49,144 |
| MySQL 8.4.13 集成测试 | 1,675 | 49,147 |
| [Docker 断线与强杀恢复](../tests/Docker/RecoveryTest.php) | 4 | 206 |
| [三节点组复制](../tests/Docker/GroupReplicationTest.php)，每个版本，GTID 模式 | 1 | 17 |

- [链式回调](../tests/Unit/SubscriptionCallbacksTest.php)覆盖注册、覆盖、清除、运行中更改和重新订阅。[XA 跳转](../tests/Integration/XaTest.php)验证跳转时的缺失授权独立于订阅。[SQLite 整理](../tests/Unit/XaChunkTest.php)验证空闲页减少、锁冲突、文件缺失或损坏和待决块恢复。
- [集合与协议](../tests/Unit/GtidSetTest.php)核对普通和带标签的二进制区间、准入差集与候选耗尽。[恢复回放](../tests/Unit/GtidRecoveryTest.php)在第 6 组 BEGIN 后中断，批量为 3 时回调顺序为 `1,2,3,4,5,4,5,6`。另注入首次换源提交失败，重开后仍为旧源、旧结构和原集合。
- [两节点复制](../tests/Integration/GtidFailoverTest.php)使用 `CDC_TEST_PORT` 和同源副本 `CDC_REPLICA_PORT`。源端准备 XA 后继续提交普通事务，副本追平时只有心跳，旧断点保持不变。首次交付失败后保留待决 XA。通过 NEXT 再次接续，按顺序收到 XA 历史行 `n=10`、改列 DDL、新行 `amount=30`。8.4 使用 blue 标签。补测副本轮转后收到 40、切回原主收到 50，两版各单独运行 2 项、36 次断言通过。两版均以 `CDC_SUBSCRIBER_USER` 和 `CDC_SUBSCRIBER_PASSWORD` 单独验证受限账号建点、重置、刷新和首次订阅。该账号仅有 REPLICATION SLAVE、REPLICATION CLIENT 及目标库 SELECT、SHOW VIEW。
- V06 以 100 张表验证普通写入、成员重新加入和并发 ALTER。8.0.46 的两笔写入之间，GTID 107 的组从 26514 到 26947，事件为 GTID、BEGIN、VIEW_CHANGE、COMMIT。8.4.13 同场景未观察到视图变更组。成员加入时两版都只交付 101、102，落盘集合与组尾的源端集合一致。窗口出现 ALTER 时拒绝采集，原断点保持不变。未观察到 TRANSACTION_CONTEXT 或 IGNORABLE。[异常组用例](../tests/Unit/ViewChangeTest.php)单独检查截断、混合和未知事件。
- 双节点测试没有执行数据库选主。V10 三节点十万笔负载、S185 大文件流量测量、所有换源与重建阶段的进程强杀仍需专项验证。

<a id="direct-results"></a>

### v8 直接续读验证

PHP 8.5.11、PHPUnit 10.5.67 下运行 `php vendor/bin/phpunit --testsuite unit`，2,898 项测试、16,065 次断言通过。

- [DirectResumeTest](../tests/Unit/DirectResumeTest.php) 通过本机回环连接模拟 MySQL，核对实际发出的复制命令。S28 的断点为 943718400，独立恢复只查询元数据，三个流式入口与有限扫描直接请求该位置。断线后使用新确认位置。模拟轮转起点不符、首事件断档、CRC32 损坏均停止且不重连。S96、S97 只在定位时探测文件头，未命中不补扫，命中后演进流从原断点读取。
- S159 覆盖自动重连、新建实例恢复和损坏 XA 块。前两组回调行 ID 为 `102,102,100`，最后一笔对应准备 G100、提交 G103。损坏组停在 G101 之后，保留待决分支。新建实例用例未实际强杀进程。
- [SubscriptionSessionTest](../tests/Unit/SubscriptionSessionTest.php) 覆盖 S160 的同类型列重排。[ContinuityTest](../tests/Unit/ContinuityTest.php) 和协议用例覆盖 S161 的窗口规则、空区间和有界读取。已更新集成及 Docker 用例，本轮未运行。模拟偏移没有生成 900 MiB 文件，V01 实测仍待执行。

## 历史摘要移除前的管理与恢复验证

> 以下为变更前的历史实测。旧用例中的前缀扫描、摘要比对及其耗时仅反映当时版本。

<a id="architecture-results"></a>

### 启动、SQL 和跳转的架构调整验证

以 `cce6379` 之后的工作区为准。PHP 8.5.11、PHPUnit 10.5.67，两个隔离 MySQL 实例均开启 GTID，使用 MINIMAL 表元数据。

| 套件 | 通过用例 | 断言 |
|---|---:|---:|
| 单元测试 | 2,888 | 15,569 |
| MySQL 8.0.46 集成测试 | 1,674 | 49,116 |
| MySQL 8.4.13 集成测试 | 1,674 | 49,119 |
| 独立 Docker 恢复测试 | 4 | 210 |

- [RollbackTest](../tests/Unit/RollbackTest.php) 验证决策严格返回值、异常与停止、损坏载荷不进入决策、重复准备和定点删除。[SeekTest](../tests/Unit/SeekTest.php) 验证刷新前准备的行继续使用 `price`，刷新后的行使用 `amount`，并逐条核对生成的 SQL。
- [SqlTest](../tests/Unit/SqlTest.php) 覆盖联合键变更、部分镜像、二进制、SET、自动时间列和 DDL 操作分类。[SubscribeTest](../tests/Integration/SubscribeTest.php) 在六种排序规则上分别使用文本主键和复合唯一键，以预处理与纯文本逆向再正向执行。每一步核对目标行和对照行。
- [SubscribeTest](../tests/Integration/SubscribeTest.php) 和 [XaTest](../tests/Integration/XaTest.php) 验证跨文件跳转、重置拒绝后续相关 DDL、缺失 XA 决策及同名分支重用。离线用 SQLite 触发器使合并失败，核对旧状态与重试结果。模拟持锁者退出后，下次持锁者清理残留工作文件。
- 上表按套件统计，规模测试单列。S51 至 S158 中仍有组合待验收。跳转发布期间的真实强杀、独立恢复库全字段回放、大规模定位成本仍需专项验证。独立 Docker 恢复测试覆盖正常订阅中的故障。

<a id="buffer-results"></a>

### S145 至 S158 验证记录

- S145 至 S148。[TableFilterTest](../tests/Unit/TableFilterTest.php) 覆盖精确表名、排除优先、大小写、混合回滚、改名进出范围及物理字节限制。准备 A、B 的保留行数为 1、0。重启更换过滤规则后只交付 A 的原有 t 行，B 不进入缺失决策，结束后无待决记录。
- S149 至 S154。[EventBufferTest](../tests/Unit/EventBufferTest.php) 强制文件缓存，核对交错迭代、下标、逆向原下标、匿名文件链接数、不可用目录、文件截断、回调失败和跳转缓存策略。[SubscribeTest](../tests/Integration/SubscribeTest.php) 在两个版本上分别以两个独立实例共用一个目录，跨库事务分别得到 id=10 和 20，清空第二个实例不影响第一个。缓存阈值 1 字节时强杀停在第 5 笔回调的进程，恢复只交付 4、5。[RecoveryTest](../tests/Docker/RecoveryTest.php) 在同样阈值下验证断线重放及源端重启。
- S155 至 S158。[XaChunkTest](../tests/Unit/XaChunkTest.php) 将 3 行拆成 3 块，COMMIT 和 ROLLBACK 均只交付一次，删除后保留的事件仍可读取。缺块、换序、坏块及替换成另一个有效块均停止。通过 SQLite 触发器中断第二块写入及终态确认，核对回滚结果。[FloatPrecisionTest](../tests/Unit/FloatPrecisionTest.php) 核对多块浮点和二进制字节。[SeekTest](../tests/Unit/SeekTest.php) 中断块发布后旧块逐字节不变，重试后同名 A 和未变化的 B 分别还原 4 和 2。双版本 [XaTest](../tests/Integration/XaTest.php) 强制文件缓存，验证 XA 恢复后的来源 SQL 和二进制镜像。
- [RowStreamTest](../tests/Workload/RowStreamTest.php) 另计 4 项、26 个断言。单整型列、8 MiB 缓存阈值、单笔 10 万行，拆成 100、1,000、10,000 个行事件，每组回调一次，逐行校验 id 和最终位点。一次本地采样 PHP 峰值依次为 23.0、23.1、23.1 MiB。另测 10 万笔单行事务。数据由本地构造，不能推算宽表内存上限或线上吞吐。磁盘写入失败通过不可用目录和 SQLite 触发器验证，未执行真实满盘实验。

<a id="runtime-results"></a>

### S131 至 S144 验证记录

- S131 至 S134。[批量确认](../tests/Unit/CheckpointBatchTest.php) 组合轮转、真实文件头样本和心跳，核对旧批次及新文件头两次分别确认。[连续性](../tests/Unit/ContinuityTest.php) 检查提前 EOF 的目标位置及实际进度。[重连分类](../tests/Unit/SubscriptionRetryTest.php) 用构造的异常验证 1040、1053、1317、3169 的阶段，覆盖带驱动 I/O 前缀的反例。[配置](../tests/Unit/ConfigTest.php) 核对 20、200 和 5000 毫秒对应的心跳上限。未测真实调度延迟，也未在源端逐一触发上述错误码。
- S135 至 S137。离线核对状态快照、时间、首笔与第二笔确认、停止及重试次数。[Docker 恢复](../tests/Docker/RecoveryTest.php) 在两个版本上断开复制连接，决策期间两处位置均为 P3，待写 0，总重连 0，连续失败 1。恢复后总重连 1，连续失败 0。回调停止时可见 STOPPING，退出后 IDLE。
- S138 至 S140。[批量确认](../tests/Unit/CheckpointBatchTest.php) 复用带标签 GTID 报文，验证普通批次、匿名组、XA 两阶段、缺失决策、轮转及结构刷新。通过 SQLite 触发器中止写入，原位点和 GTID 一起保留。[本地断点](../tests/Unit/CheckpointStoreTest.php) 拒绝旧版本和非法标识。[双版本集成](../tests/Integration/SubscribeTest.php) 跨文件跳到第三组前得到第二组 GTID，重置到第四组后得到第四组 GTID。
- S141 至 S144。[事务限额](../tests/Unit/TransactionLimitTest.php) 覆盖同一 ROWS 多行、DDL 与 DML 共用额度、物理组长度恰好达标及超出一字节、XA 重启后收紧限额再放宽。无 GTID 时从 BEGIN 计入同组外库字节。跳转工作库先建表再恢复继承的超限准备段时，正式结构、待决 XA 和位点均未改变。双版本实测以两行上限读取三行事务，订阅和跳转均拒绝且正式断点不变，未进入断线回调。只读入口可读，放宽到三行可完成跳转。没有据此推算安全内存上限。

<a id="disconnect-results"></a>

### S121 至 S130 验证记录

- [SubscriptionRetryTest](../tests/Unit/SubscriptionRetryTest.php) 共 25 项，验证重连次数、三个阶段、严格返回值、异常对象、半笔事务丢弃、等待期间 stop、已加载断点丢失与各入口不配置重连时的行为。以构造的报文和异常验证计数归零、证书和协议错误分类。使用本机未监听端口触发建连失败。
- [RecoveryTest](../tests/Docker/RecoveryTest.php) 的 LiveReconnect 在 MySQL 8.0.46、8.4.13 各运行一次。首次 AUTO 先观察到 CONNECT 1、2，再启动容器并建点。错误密码返回 1045，业务回调主动抛出 mysqli 超时异常时原样向上传播，两者均未进入断线决策。原有历史重建用例也检查了摘要不符时不重连。
- 终止复制连接时，批量 3 的决策读取 P3，持锁期间同实例及其他实例均无法接管。重连后完整交付序列为 1、2、3、4、5、4、5、6。逐笔模式使用 id 7、8、9 对照 S127，7 未重发，8 按 n 解码，改表后 9 按 amount 解码。
- 准备 id=10 的 XA 分支后交付普通行 11，重启源端容器。断线决策期间仍有一条待决记录，源端恢复后提交 XA，最终交付顺序为 11、10，待决数为 0，严格恢复得到相同断点。服务端可能先用 EOF 结束常驻流，须与有限扫描结束和未知响应分开处理。

<a id="checkpoint-results"></a>

### S111 至 S120 验证记录

- 第一步通过 2,799 项单元测试。[SeekTest](../tests/Unit/SeekTest.php) 使用 SQLite 触发器统计工作库 UPDATE，跳过 1,001 笔普通写入和 1,001 笔空事务时共 0 次。另一组依次处理建表、XA 准备、XA 提交及普通写入，只更新 3 次，末笔时间为 456。
- 第二步由 [ConfigTest](../tests/Unit/ConfigTest.php) 和 [CheckpointBatchTest](../tests/Unit/CheckpointBatchTest.php) 验证默认值、数量、心跳、停止、异常重放、回滚、轮转、缺失决策与 SQLite 写入失败。S117 中断后仅重放未确认的 106 及后续事务，106 的行使用 `amount`，107 恢复准备段时使用 `id`。交错序列只写 P103、P105、P107、P108。
- S116 在 MySQL 8.0.46 和 8.4.13 上由 [SubscribeTest](../tests/Integration/SubscribeTest.php) 各启动独立 PHP 消费子进程，批量 3，刷新间隔 60 秒。第 5 笔回调内阻塞，父进程核实 P3 后发送 SIGKILL。重新打开断点仍为 P3，续订仅交付 4、5，正常停止后为 P5。这里强杀的是消费进程，未模拟整机断电。
- S120 与 V08 共用 [RowStreamTest](../tests/Workload/RowStreamTest.php)。全套 4 项、26 次断言通过。另将 10 万笔单行事务独立重复 3 轮，每轮先逐笔再合并，下表取中位数。两条路径均依序交付 id 1 至 100,000，末位点及历史摘要完全相同。

| 每批业务事务数 | 位点 UPDATE 次数 | 耗时毫秒 | 每秒事务数 | PHP 峰值 |
|---:|---:|---:|---:|---:|
| 1 | 100,000 | 4,949.1 | 20,206 | 11.1 MiB |
| 1,000 | 100 | 1,842.1 | 54,286 | 11.1 MiB |

本地临时目录使用 WAL 和 `synchronous=FULL`，计时包含输入构造、解码、同步回调、SQLite 提交及统计写入的触发器。间隔设置为 60 秒以隔离数量条件。未计网络及实际下游 I/O，不能从这组数据推算生产吞吐或 SQLite 单独耗时。

<a id="header-results"></a>

### S101 至 S110 验证记录

- S101、S102 由 [BinlogScannerTest](../tests/Unit/BinlogScannerTest.php) 检查提前轮转没有交付或继续读取，[SqlTest](../tests/Unit/SqlTest.php) 和 [FloatPrecisionTest](../tests/Unit/FloatPrecisionTest.php) 检查零符号、逆向参数及 XA 恢复值。
- S103 至 S106 由 [SeekTest](../tests/Unit/SeekTest.php) 和 [BinlogScannerTest](../tests/Unit/BinlogScannerTest.php) 校验三态集合、断点摘要和二分边界。在 100 个模拟文件中，最新文件头已命中时，遍历全部分界点，每次最多再探测 7 次。[SubscribeTest](../tests/Integration/SubscribeTest.php) 在两版 MySQL 各轮转 6 次，定位第 3 组得到 id=3，重置到第 4 组之后读到第 5 组。百文件的建连次数与流量仍需实测。
- S107、S108 由 [SchemaSnapshotReaderTest](../tests/Unit/SchemaSnapshotReaderTest.php) 验证并发上限、乱序完成、来源冲突和异常收尾。[BootstrapTest](../tests/Integration/BootstrapTest.php) 在两版 MySQL 对比串行和并发快照。
- S109、S110 由 [ContinuityTest](../tests/Unit/ContinuityTest.php) 和 [SubscriptionSessionTest](../tests/Unit/SubscriptionSessionTest.php) 验证心跳、集合变化、缺失集合和连续轮转。实机订阅与[独立恢复测试](../tests/Docker/RecoveryTest.php) 按源端文件头实际结束位置核对断点。

**V05 结构读取采样**　在本机隔离的 MySQL 8.4.13 上运行 [SnapshotTest](../tests/Workload/SnapshotTest.php)，每张表有主键和一个普通索引。下表记录第二轮完整采样。两轮均通过，每轮 1 项、21 次断言，三个规模的串行与并发快照逐项相同。

| 表数 | 每种路径 SHOW CREATE 次数 | 单连接毫秒 | 4 连接毫秒 |
|---:|---:|---:|---:|
| 100 | 100 | 55.3 | 20.3 |
| 1,000 | 1,000 | 513.9 | 152.9 |
| 5,000 | 5,000 | 2,478.8 | 754.0 |

每档先串行再并发，缓存可能影响结果。计时含字典查询、临时连接和索引解析，未计入主连接建立、建表、P0 到 P1 的窗口校验或 SQLite 发布。V05 的持续写入、DDL 和轮转注入需另测。

<a id="scan-results"></a>

### S91 至 S100 验证记录

- S91、S92、S94、S95、S97 由 [BinlogScannerTest](../tests/Unit/BinlogScannerTest.php) 构造组内中断、组尾替换、真假终点、长度截断、标识冲突和两次读取不一致。额外验证混合 QUERY 之后仍能找到真实组尾，且不预读下一组。带标签文件头由 [SeekTest](../tests/Unit/SeekTest.php) 验证，8.4 上 [XaTest](../tests/Integration/XaTest.php) 以大写标识定位真实带标签的组。
- S93 在 [ContinuityTest](../tests/Unit/ContinuityTest.php) 中用同一份无 STOP 轮转样本对照新旧清单。S96 在 [SubscribeTest](../tests/Integration/SubscribeTest.php) 中使用真实复制流和人工替换的本地摘要，分别得到 INVALID_POSITION 与 HISTORY_MISMATCH。未在扫描途中主动重建源端日志或强杀 MySQL。
- S99 在 [SeekTest](../tests/Unit/SeekTest.php) 以同名目录阻止删除，验证提交结果、释放锁、保留登记及重试。S100 在 [SqlTest](../tests/Unit/SqlTest.php) 核对低精度浮点、非有限值、JSON、空间列、空成员、负时间及多目标 DDL。
- S98 使用 [ScanTest](../tests/Workload/ScanTest.php)。每个实例对同一范围执行四次读取，每种模式均为 **4,352 个物理事件、33,743,104 字节**，同实例的终点文件和历史摘要一致。每版 1 项、16,396 次断言通过，单列统计。

| MySQL | HEADER 毫秒 | GTID 毫秒 | SCHEMA 毫秒 | FULL 毫秒 | 各模式 PHP 峰值 |
|---|---:|---:|---:|---:|---:|
| 8.0.46 | 194.6 | 183.6 | 187.8 | 193.7 | 12 MiB |
| 8.4.13 | 193.1 | 202.3 | 205.6 | 211.0 | 12 MiB |

每种模式各测一次，计时含连接、前缀校验和扫描中的断言。统计字节排除复制连接的模拟轮转及起始格式描述。此样本用于检验一致性，不能推算大文件定位的提速比例。

## 早期字段、负载与故障采样

<a id="field-results"></a>

### 734f6c7 字段验证

测试在提交 `734f6c7` 前的工作区执行。PHP 8.5.11、PHPUnit 10.5.67，单元测试 **2,719 项、14,354 次断言通过**。本轮新增 S47 至 S50 共 4 项，4 项通过。计分限于上述样本。配置 `serialize_precision=6`、`precision=5` 另跑 219 项离线测试、2,375 次断言通过。独立 Docker 恢复套件 2 项、54 次断言通过，包含待决 XA 跨文件恢复和进程强杀重启。

| MySQL | GTID | 元数据 | 集成用例 / 断言 | 低精度配置字段复测 | S12 万行回放 | V09 宽表与大字段 |
|---|---|---|---:|---:|---:|---:|
| 8.0.46 | OFF | MINIMAL | 1,665 / 48,704 | 91 / 664 | 163.7 ms | 284.5 ms |
| 8.0.46 | OFF | FULL | 1,665 / 48,704 | 91 / 664 | 151.5 ms | 274.6 ms |
| 8.4.13 | ON | MINIMAL | 1,665 / 48,705 | 91 / 664 | 159.8 ms | 286.9 ms |
| 8.4.13 | ON | FULL | 1,665 / 48,705 | 91 / 664 | 153.8 ms | 287.4 ms |

每组使用 ROW、CRC32、完整行镜像，部分镜像用例另设写入会话。低精度复测使用同样的两个 PHP 参数，与完整套件重叠。每组 S12 通过 10,108 次断言。[V09](../tests/Workload/FieldVolumeTest.php) 通过 1,014 次断言，均交付 11 笔、1,001 行，PHP 进程峰值约 22 MiB。耗时包含订阅连接、历史检查、断言和 SQLite 确认，取自本机 Docker 单次执行，仅作回归参考。

- S47 的 `1.2345678901234567` 在三种配置下均精确往返。[FloatPrecisionTest](../tests/Unit/FloatPrecisionTest.php) 另核对负零、非正规数、接近上限的值和部分镜像。旧版待决载荷报 `INVALID_XA`。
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

四组 [S12 回放](../tests/Workload/ReplayTest.php) 分别通过 10,108 次断言。[独立恢复测试](../tests/Docker/RecoveryTest.php) 另建 8.0 和 8.4 实例，2 项、54 次断言通过，覆盖历史替换、重启、待决 XA 和强杀恢复。S46 建表后的首行成员为 `61`、`00612C62`，ALTER 增加成员后重启读取第二行得到 `E9`、`0061`，结构演进和重新采集的列定义一致。空位串、72 位成员及 latin1 转换另有离线覆盖。

<a id="startup-samples"></a>

#### V01 与 V05 启动采样

Apple M4，本机 Docker，启动采样未启用 TLS 和协议压缩。以下各取一次，连接数与复制请求数来自源端 Connections 差值和通用查询日志。V01 用 8.0.46、FULL，对同一前缀计时至 `events()` 首个模拟 ROTATE，不含后续业务写入和回调。

| P0 与 P1 相同 | `ad35060` | 本轮 | 总连接数 | Binlog Dump 次数 |
|---|---:|---:|---:|---:|
| 1,049,050 | 36.16 ms | 19.26 ms | 3 → 2 | 2 → 1 |
| 134,258,461 | 1,350.38 ms | 681.42 ms | 3 → 2 | 2 → 1 |

另在 [HistoryTest](../tests/Integration/HistoryTest.php) 验证初始落盘失败时不交付，排除冲突后可重试。直接 AUTO 订阅跳过起点前的 900000，只交付 900001，RESUME 后收到 900002。未测 1,024 MiB、实际网络字节数和所有入口的首笔回调延迟。

V05 用 8.4.13、MINIMAL，每表一个主键和一个普通索引。只计 `SchemaSnapshotReader::read()`，100、1,000、5,000 张表分别执行 100、1,000、5,000 次 SHOW CREATE TABLE，另各有 3 次批量查询，耗时 50.8、468.6、2,468.5 ms。另在 5,000 张表上用通用查询日志确认以下注入均发生在两次源端位点查询之间。

| 窗口内操作 | P0 → P1 | 实际结果 |
|---|---|---|
| 100 笔 INSERT | `binlog.000019:1999` → `30599` | 2 次 Binlog Dump，首回调约 2,496 ms，依次收到 id 1 至 100，最终确认 30599 |
| 1 条 ALTER | `binlog.000020:1999` → `2203` | 窗口检查失败，无新断点 |
| 1 次轮转 | `binlog.000021:1999` → `binlog.000022:1999` | 拒绝跨文件采集，无新断点 |

<a id="local-samples"></a>

#### V07 与 V08 本地对照

[RowStreamTest](../tests/Workload/RowStreamTest.php) 构造连续事件，核对每行主键、回调次数、最终位点和 SQLite 写入次数。按工作区与基线交替执行各三次，取中位数。包含构造流、解码、回调、SQLite WAL 和 `synchronous=FULL` 确认，SQLite 位于本机临时目录，未计网络及下游 I/O。

| 10 万行的拆分方式 | `ad35060` | 本轮 | 两组 PHP 峰值 |
|---|---:|---:|---:|
| 1 笔、100 个 WRITE_ROWS | 129.7 ms | 105.9 ms | 69.8 MiB |
| 1 笔、1,000 个 WRITE_ROWS | 132.5 ms | 109.3 ms | 69.9 MiB |
| 1 笔、10,000 个 WRITE_ROWS | 160.3 ms | 135.5 ms | 69.9 MiB |
| 10 万笔、每笔一行 | 5,217.4 ms | 4,862.1 ms | 9.9 MiB |

V07 按代码路径推导，严格检查从每行一次变为每个 ROWS 事件一次，未插桩计数。V08 每秒约 19,167 → 20,567 笔，另用 PDO 语句类单独计数，普通位点 UPDATE 预处理从 100,000 次降至 1 次，两组均独立确认 100,000 次。DDL 交替、写入失败重试、旧位点冲突和重开由 [SubscriptionSessionTest](../tests/Unit/SubscriptionSessionTest.php) 覆盖。所有耗时仅描述本机样本。

### ad35060 验证

基线 `67d1f5c`，含本轮工作区变更。PHP 8.5.11、PHPUnit 10.5.67，单元套件 **2,571 项、12,229 次断言通过**。使用两个隔离的 Docker 实例，均为 ROW、完整行镜像和 CRC32。每次切换 `binlog_row_metadata` 后重新建立连接，分别执行集成套件和独立的 [S12 回放](../tests/Workload/ReplayTest.php)。各行是同一套用例在不同配置下的结果。

| MySQL | GTID | 元数据 | 集成用例 / 断言 | S12 回放耗时 |
|---|---|---|---:|---:|
| 8.0.46 | OFF | MINIMAL | 1,589 / 48,152 | 153.4 ms |
| 8.0.46 | OFF | FULL | 1,589 / 48,152 | 152.9 ms |
| 8.4.13 | ON | MINIMAL | 1,589 / 48,153 | 149.1 ms |
| 8.4.13 | ON | FULL | 1,589 / 48,153 | 151.0 ms |

[独立恢复测试](../tests/Docker/RecoveryTest.php) 另建临时实例，8.0 使用 CRC32，8.4 开启 GTID 且关闭校验。共 2 项、54 次断言通过，覆盖历史替换、正常重启、待决 XA 跨文件恢复和强杀重启。S12 每组 1 项、10,108 次断言，均交付 100 笔 DML、1 笔 DDL、10,000 行。耗时为单次记录，不作为吞吐承诺。

### 早期离线回归

提交 `67d1f5c` 的离线记录，PHP 8.5.11、PHPUnit 10.5.67。运行 `php vendor/bin/phpunit --testsuite unit --no-progress --do-not-cache-result`，**2,566 个测试、12,194 个断言全部通过**。这次使用本地 SQLite、固定日志和构造的事件，未连接 MySQL。下表列出可复核的结果。

| 场景 | 实际结果 |
|---|---|
| S40、S41 | 重构前移除 WRITE_ROWS 后只交付 CREATE 和 DROP，位点仍到 895。修复后在 XID 处报 `HISTORY_MISMATCH`，位点保留在 384。恢复完整日志后依次交付 INSERT 和 DROP，位点 895，摘要与完整组一致。只读路径在历史跟踪与具名行解码层验证 |
| S42 | SQLite 重开后 a 的列为 `id, right_v`，b 的列为 `id, left_v`。后续改名后的 c 为 `id, left_v, score`，不存在 tmp |
| S43 | 逐行核对 1 至 100000，回调 1 次。SQLite 触发器记录到 0 次表结构写入。混合事务首次失败无写入，重试成功后结构插入 1 次 |
| S44 | MINIMAL 和带成员元数据的行事件均恢复原始字节。列顺序为 e、s，主键顺序为 s、e。严格模式拒绝不完整 XA 镜像，允许部分镜像后可重试 |
| 首次采集 | [字典样本](../tests/Unit/SchemaSnapshotReaderTest.php) 按建表声明还原索引 z、a 及复合列顺序。字典与建表语句的索引算法冲突时停止。采集窗口拒绝带错误码的 BEGIN、保存点、运维和 XA 控制语句 |

### 首轮实测

基于 `91ac108` 之后的开发工作区，PHP 8.5.11、PHPUnit 10.5.67。首轮 S01 至 S12 按当时的契约共 **12/12** 通过。当时 S08 只交付 29 笔提交，未验证新增的 8 次回滚回调。S01 用真实日志固定采样位置验证窗口判定，未模拟并发写入压力。随后增加了 S13 和 S10 的摘要断言，并调整了历史事件头读取和文件位置 4 的分支。本轮已复验 S13、S10 和历史读取分支。S14 至 S20 为事后补充的验收分类。

| MySQL | GTID / 校验 / 元数据 | 集成用例 / 断言 | S12 回放耗时 | PHP 峰值 |
|---|---|---:|---:|---:|
| 8.0.46 | OFF / CRC32 / MINIMAL | 1,576 / 47,895 | 151.9 ms | 10 MiB |
| 8.4.13 | ON / NONE / MINIMAL，校验 CA | 1,576 / 47,902 | 150.5 ms | 10 MiB |
| 8.4.13 | ON / CRC32 / FULL，lower_case_table_names=1 | 1,576 / 47,903 | 145.4 ms | 10 MiB |

- 独立 Docker 重置与重启测试共 2 项、54 次断言。S12 每组单独执行 1 项、10,108 次断言。
- S12 在写入完成后开始计时，包含连接、摘要验证、逐行断言、SQLite 提交和两次断点重载。内存为含 PHPUnit 的 PHP 进程峰值。每组只有一次样本，未计入业务下游 I/O，不作为吞吐承诺。
