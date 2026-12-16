# 回归用例

## Binlog 事件

[binlog](binlog/) 下的样本来自本地临时 MySQL 容器的复制连接。每行一个十六进制事件，保留公共头和完整尾部，不含网络包头、OK 字节或磁盘文件魔数。只包含测试库 `cdc_test` 的合成数据。

以下三组记录完整复制流。

| 文件 | 版本 | 校验 | GTID |
|---|---|---|---|
| `mysql80-crc32.hex` | 8.0.46 | CRC32 | OFF |
| `mysql84-gtid-crc32.hex` | 8.4.13 | CRC32 | ON |
| `mysql84-none.hex` | 8.4.13 | NONE | OFF |

采集时从文件中间记录断点，在隔离实例依次建表 `probe (id INT PRIMARY KEY, s VARCHAR(30))`、插入 `(1, 'abc')`、删表并轮转日志。从断点重读至首次心跳，每组 16 个事件。[BinlogStreamTest](../Unit/BinlogStreamTest.php) 还会在内存中修改样例，验证损坏的 CRC、格式描述和算法切换。

- [EventTest](../Unit/EventTest.php) 参考 [Canal QueryLogEventTest](https://github.com/alibaba/canal/blob/89ce385dd94a8d48bf5916ed914b8be67da2e172/dbsync/src/test/java/com/taobao/tddl/dbsync/binlog/event/QueryLogEventTest.java) 的标准状态变量、中文表名和截断边界。私有协议扩展不在支持范围。
- [ReplicationTest](../Integration/ReplicationTest.php) 参考 [Maxwell BinlogConnectorReplicatorTest](https://github.com/zendesk/maxwell/blob/ee01abdf6463f1eeb887df60e72166bf6d6ede2c/src/test/java/com/zendesk/maxwell/replication/BinlogConnectorReplicatorTest.java) 的跨表事务场景。读到第一张表的写入事件后释放生成器，按文件位点重新打开流，核对事务标识、语句、表映射和 XID。此用例不测试自动重连、GTID 定位或事务级投递。

## 带标签 GTID 和 XA

[离线测试](../Unit/XaTest.php) 使用三份各含 40 个事件的真实复制流。`xa80-anonymous.hex` 来自 MySQL 8.0.46，匿名事务及 CRC32。`xa84-tagged.hex`、`xa84-tagged-crc32.hex` 来自 MySQL 8.4.13，均开启 GTID 并使用 `order_1` 标签，校验分别为 NONE 和 CRC32。每组包含两阶段准备、单阶段提交、普通事务和日志轮转，随后回滚一个分支并提交另一个分支。`gtid84-max.hex` 单独保留 8.4 的极值事件，使用 32 字符标签和事务序号 `9223372036854775806`。

[集成测试](../Integration/XaTest.php) 在隔离实例中验证 32 个待决分支交错提交与回滚、进程强杀重读、位点更新失败，以及回调遇到 1205 锁等待超时和 1213 死锁时的恢复行为。

## 行事件字段

`fields80-minimal.hex` 和 `fields84-full.hex` 分别采自 MySQL 8.0.46（MINIMAL）和 8.4.13（FULL）。两者均使用 CRC32 和完整行镜像，文件名中的模式指 `binlog_row_metadata`。每份只截取三对 TABLE_MAP 与行事件，对应插入、将 `b` 从 4000000000 更新为 2、删除。

[离线测试](../Unit/RowDecoderTest.php) 包含 23 列测试表的建表语句和预期值，覆盖生成列和不可见列，分别在提供和省略表结构时检查行镜像。[真实写入测试](../Integration/RowDecoderTest.php) 参考 [Maxwell ColumnDefTest](https://github.com/zendesk/maxwell/blob/ee01abdf6463f1eeb887df60e72166bf6d6ede2c/src/test/java/com/zendesk/maxwell/schema/columndef/ColumnDefTest.java) 的整数范围与多字节字符场景，以及 [Canal JsonConversion_Json_ValueTest](https://github.com/alibaba/canal/blob/89ce385dd94a8d48bf5916ed914b8be67da2e172/dbsync/src/test/java/com/taobao/tddl/dbsync/binlog/JsonConversion_Json_ValueTest.java) 的转义键和嵌套数组场景。运行时从隔离实例采集结构并读取真实复制流。

## DDL 回归用例

执行 `composer test:unit` 即可离线重放。用 `vendor/bin/phpunit tests/Unit/Schema --list-tests` 查看全部名称。每条独立 SQL 有自己的编号。需要前序表结构的语句按文件或上游方法分组，依次执行。

| 来源 | 仓库内的输入 | PHPUnit 数据集 |
| --- | --- | ---: |
| Canal `alter` | 80 对原始输入和最终建表脚本，1,430 条输入 | 80 |
| Canal `table` | 39 对原始输入和最终建表脚本，784 条输入 | 76 |
| Canal 其他 | 8 个独立脚本和 6 个 Java 测试类中的 SQL | 96 |
| Maxwell `ddl` | 5 个文件，每行单独测试，保留上游原始集与派生集之间的重复 | 1,477 |
| Maxwell `schema`、`serialization` | 6 个建表文件和 7 个序列化脚本中的 SQL | 13 |
| Maxwell `inline` | Java 测试及 JSON 测试中的 SQL | 406 |

## 如何看结果

[DdlRegressionTest](../Unit/Schema/DdlRegressionTest.php) 统一运行三类回归。

- 本地 33 组共 154 条 DDL 来自 [SchemaCases](../Support/SchemaCases.php)。每步应用后都在新仓库中重载快照，再与 [本地固定预期](local/expected.json) 比较。每组按 SQL 顺序一行记录一个步骤。缺少用例、预期或步骤数量不一致都会报错。
- Canal 配对脚本逐条保存和重载结构，最后与对应 `mysql_*.sql` 的建表结果比较。
- Canal 和 Maxwell 的其余用例按各项目的 `expected.json` 逐条检查。每个输入必须有对应预期，少了用例或多了未登记的用例都会报错。

本地预期取自隔离的 MySQL 8.0.46 和 8.4.13，两版逐步查询结果一致。表名和索引名按名称排序，列及复合索引成员保留原始顺序。`SHOW CREATE TABLE` 用于确认显式索引算法。另按原始 DDL 补充外键隐式索引来源 `implicitIndexes`，并在复杂 CASE 用例中保留表达式原文和 `rawExpressions` 标记。新增用例时，应先用真实数据库核对每步结构，单元测试不会生成或覆盖预期。

### 上游用例标记

- `[结构]` 检查库和表的排序规则、表引擎、索引、列顺序和列定义，再检查快照重载。列数组依次为名称、序号、类型、可空性、键标记、字符集、排序规则、额外属性和生成表达式。
- `[拒绝]` 要求抛出指定原因的 `SchemaException`，并验证原有结构不变。这些输入包括错误 SQL、版本或方言差异、非表对象、缺失前置表等。可用 `--filter '拒绝'` 单独运行。
- `[混合]` 包含成功与拒绝两种步骤。某一步被拒绝后，测试用未变化的结构检查后续输入。线上遇到不能处理的变更仍应停止消费。

`expected.json` 固定离线回归预期。`setup` 为缺少前置对象的样例提供最小表或数据库。`database` 指定起始库，`use` 只切换下一条 SQL 的默认库。`serverVersion`、`sqlMode` 和 `lowerCaseTableNames` 指明版本条件、会话引号规则和库表名大小写。测试不会自动重写预期。

## 当前回归结果

以下统计保留重复语句和组内上下文，排除 USE、前置 SQL、参考结果及本地组合。结构应用数包含不改变列定义的分区维护等操作。有效的原始输入、异常输入和其他方言共同构成分母。

| 输入来源 | SQL 步骤 | 应用 | 预期拒绝 |
| --- | ---: | ---: | ---: |
| Canal | 2,328 | 2,304 | 24 |
| Maxwell | 2,179 | 2,096 | 83 |
| 合计 | 4,507 | 4,400 | 107 |

107 条拒绝中，51 条属于非持久表对象或上游过滤样例，12 条带旧式 `YEAR(3)`，9 条来自分布式扩展或外部表，6 条涉及对象冲突或缺失，6 条涉及字符集或排序规则，3 条为无显式列定义的 SELECT 建表。其余 20 条包含截断、非标准写法及未支持的选项。可用 `vendor/bin/phpunit tests/Unit/Schema/DdlRegressionTest.php --list-tests | grep -E '拒绝|混合'` 按组定位。

## 真实数据库核对

[SchemaMysqlTest](../Integration/SchemaMysqlTest.php) 为每组创建随机库，每步查询 `information_schema`，逐列核对名称、序号、类型、可空性、键标记、字符集、排序规则、EXTRA、生成表达式，并核对存储引擎、索引类型、成员和前缀。对有索引的表，另从 `SHOW CREATE TABLE` 核对显式保留的 `USING BTREE` 和 `USING HASH`，再重建仓库并加载快照。数据库预期由服务器独立给出。每列还会经过 `SnapshotCodec::decodeColumn()` 导入再导出，验证数据字典转换。专门的 CASE 用例分别检查保留的 SQL 原文和服务器规范化表达式，其余用例继续逐字对比表达式。

- [mysql8.txt](mysql8.txt) 列出额外验证的 1,001 个单库样例。上游语料中有依赖固定库名、目录或其他引擎的语句，不能直接全部提交到同一个服务器。增加清单项前要检查实际操作范围和前置条件。
- 另外覆盖 Canal 非空配对脚本及 6 个独立脚本、Maxwell 6 个建表文件、23 个单库集成方法和 2 组大小写样例。部分限定库名换成当前随机库。`create.sql` 和新增单库清单使用 `STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION`，以兼容历史时间戳默认值。
- 本地组合包含 178 组 FIRST/AFTER 变更、列名互换和后续列名引用，另测同条 ALTER 多次改名、引擎切换与索引算法、外键隐式索引替换、函数索引、混合分区操作、未加引号的排序列名 `modify`、五位和六位版本注释、会话模式、生成列和字符集转换。
- 另有 117 组索引变更组合，覆盖 10 种原列声明在 DROP、RENAME、CHANGE 后复用列名的位置变化，以及复合索引成员的增加、删除和重命名。每组都要求 MySQL 实际执行成功。
- Docker MySQL 8.0.46 与 8.4.13 各跑 1,522 组 DDL 对照，每版本 4,347 个步骤，含前置 DDL 和本地组合。每组都读取实例的 `lower_case_table_names`。模式 0 会核实 3 个预期的找不到表错误，模式 1 按源库转换库表名，包括西里尔字母和带点大写 I。运行方式见 [项目测试说明](../../README.md#测试)。
- 离线集合中的 MariaDB 条件子句按样例回归。未使用 MariaDB 或 PolarDB-X 服务器做结构对照。回归通过不能单独证明生产环境的 binlog 行解码或断点恢复正确。

## Canal

来源为 [alibaba/canal 的原始 DDL 脚本](https://github.com/alibaba/canal/tree/89ce385dd94a8d48bf5916ed914b8be67da2e172/parse/src/test/resources/ddl) 和 [MySQL 解析测试](https://github.com/alibaba/canal/tree/89ce385dd94a8d48bf5916ed914b8be67da2e172/parse/src/test/java/com/alibaba/otter/canal/parse/inbound/mysql)，采用 [Apache License 2.0](https://github.com/alibaba/canal/blob/89ce385dd94a8d48bf5916ed914b8be67da2e172/LICENSE.txt)。

- 原样收录 `resources/ddl` 下全部 246 个文件，包括 11 对空脚本。`table` 部分文件将完整序列重复多轮，[SchemaCases](../Support/SchemaCases.php) 为每轮创建独立空库，不删除重复语句。
- MySQL 8.4.13 的时间戳默认行为与 `alter` 第 3、11、22、35、62、65 组及 `table` 第 3 组不同。`alter` 第 64 组的上游快照多一个唯一索引。仅在加载参考结果时按组调整，保留原始 SQL。
- `inline` 按类名和方法名保存从 Java 提取的 SQL。解析器测试中的独立输入分别执行。

## Maxwell

Copyright 2025 Zendesk. Licensed under the [Apache License 2.0](https://github.com/zendesk/maxwell/blob/ee01abdf6463f1eeb887df60e72166bf6d6ede2c/LICENSE).

来源为 [zendesk/maxwell 的 SQL 测试资源](https://github.com/zendesk/maxwell/tree/ee01abdf6463f1eeb887df60e72166bf6d6ede2c/src/test/resources/sql) 和 [Java 测试](https://github.com/zendesk/maxwell/tree/ee01abdf6463f1eeb887df60e72166bf6d6ede2c/src/test/java/com/zendesk/maxwell)。

- 原样收录 `sql/ddl`、`sql/schema` 和 `sql/serialization` 下全部 18 个文件。`mysql-test.sql`、`mysql-test-fixed.sql`、`mysql-test-errors.sql`、分区和 GIS 输入均默认运行。
- `inline` 将 Java 内嵌 SQL 按类和方法转换为 JSON，保留字符串拼接、转义和语句顺序。包含 `DDLParserTest`、`DDLIntegrationTest`、`DDLResolverTest`、`LowerCaseDDLIntegrationTest`、`MariaDBSyntaxTest`，也收录了上游注释掉的 3 组 MariaDB 用例。`DDLSerializationTest` 的输入来自 `serialization`。另收录其他测试中的静态 DDL、按类型展开的建表语句，以及 `sql/json` 中的 DDL 和切库指令。
- 这里回归表结构演进。Java 框架、消息过滤、输出 JSON 格式及运行时服务配置不在断言范围内。`resources/ddl/5.7` 和 `8.0` 存放带占位符的语法说明，不是可重放的 SQL 测试输入。
