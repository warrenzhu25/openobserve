# 第 5 篇：后台 Compactor、多级缓存、VRL 流水线与统一告警引擎

走到这里，OpenObserve 的主干骨架已经完整立起来了：对象存储 S3 + Parquet/Vortex 负责极致省钱，分桶 Snappy/CRC32 WAL + Arrow MemTable 写入管线扛住高吞吐，DataFusion + 四级剪枝漏斗负责极速查询，同一套 `StreamType` 底座统一了 Logs、Metrics、Traces 和 RUM。

但在真实生产环境中，一个开源项目“跑通 Demo”和“稳定跑满三年”之间，隔着四座必须亲手铲平的大山：
1. **小文件风暴**：Ingester 为了低延迟和防丢数据，每隔几十秒就会向 S3 刷出几 MB 的小 Parquet 文件，一天下来就是几万个碎文件，如何合并且不引发灾难性的写放大？
2. **过期删数并发 404**：删除 30 天前的过期日志或已被合并的旧文件时，万一某台 Querier 正在读取这个文件，直接 `DELETE` S3 对象就会把线上查询炸出 `404 Not Found`，怎么保证安全？
3. **热点查询回源税**：50 个研发同时开着“最近 1 小时报错大盘”每分钟自动刷新，如果每次都去 S3 拉取同样的文件，延迟和 S3 请求费都会爆表，多级缓存该怎么分层？
4. **脏数据清洗与实时/定时告警**：日志里的手机号、银行卡怎么在落盘前安全脱敏？如何在不引入外部 Flink（分布式流计算引擎）/ Logstash 的情况下，既支持毫秒级关键字实时告警，又支持 5 分钟窗口聚合定时告警？

这一篇，我们把这四块决定生产生死的拼图彻底拆解清楚。

---

## 一、零门槛前置知识：理解后台治理的四个核心概念

1. **写放大（Write Amplification）**：假设一个小时内分 10 次累计新写入 100 MB 原始数据（每次 10 MB）。如果后台压缩任务每来 10 MB 就把之前累积的旧文件重新读出来、解压、拼在一起再重新压缩写回 S3，累计写入总量就是 `10 + 20 + ... + 100 = 550 MB`——约 **5.5× 写放大**（若每次都重写整小时 100 MB 文件，则可达 10×）。写放大不仅消耗 CPU 和内存，在按 PUT 计费的对象存储上还会直接放大 API 费用。
2. **LRU vs Time-LRU 缓存淘汰**：经典 **LRU（最近最少使用）** 只看谁最近被访问过；但在可观测性场景里，一次偶然的“查 6 个月前历史审计日志”如果把大量冷文件塞进缓存，会把正在被几十个大盘高频访问的“最近 1 小时热数据”全部挤出缓存（缓存污染）。**Time-LRU** 同时结合文件的**数据时间戳新鲜度**和访问热度，优先淘汰陈旧历史文件，天然克制一次性历史冷查带来的缓存污染。
3. **两阶段延迟删除（Two-Phase Deletion / Grace Period）**：分布式系统删除共享文件的铁律——绝不“一步物理删除”，而是先在元数据目录里把文件逻辑摘除（让新查询不再看到它），等待一段足以覆盖所有在途长查询的**宽限期（Grace Period）**之后，再执行真正的物理 `DELETE`。
4. **VRL（Vector Remap Language）**：由云原生日志采集器 Vector 社区打造的高性能、内存安全、强类型日志转换 DSL（领域特定语言）。与传统正则表达式或臃肿的 Logstash Grok（正则文本提取插件）相比，VRL 在编译期就能校验语法和类型安全，运行在 Rust 内部几乎零序列化开销，执行速度比解释型脚本快一个数量级。

---

## 二、全景数据闭环：从写入清洗到后台整理与缓存加速

把 VRL 流水线、实时/定时告警、Compactor 与多级缓存拼回全景图，OpenObserve 的完整数据生命周期就彻底闭环了：

```text
  写入数据 ---> [ VRL 沙箱 / QuickJS 实时清洗 & 维表富化 ]
                         |
                         v
  [ Ingester: WAL + MemTable ] ---> [ 热路径实时告警匹配 ] -> 毫秒通知
          |
          | 刷出初始小 Parquet 至 S3 + file_list
          v (异步巡检: 每 10 秒)
  [ Compactor 后台整理节点 ]
  1. 一致性哈希分摊流任务 / 失败超时重调度
  2. 合并小文件 -> 大 Parquet/Vortex
  3. 构建 32B .bf & Tantivy .ttv/.puffin
  4. 指标降采样 & 两阶段安全删数
          |
          v
  [ Querier(Interactive/Bg) ] <-- [ 内存+NVMe 磁盘缓存 ] <-- S3
          ^
          | (定时聚合查询)
  [ Scheduler 调度节点 ] ---> 定时告警状态机 (租约/静默/恢复/Incident)
```

> **图注（首次出现术语速览）**：`QuickJS`（轻量级嵌入式 JavaScript 运行时引擎）；`Incident`（将同一根因引发的多条告警聚合而成的故障工单）。

---

## 三、后台 Compactor：防写放大合并状态机与两阶段安全删数

OpenObserve 将后台整理彻底抽离为无状态、可独立水平扩缩容的 **`Role::Compactor`** 节点（单机模式下寄宿在 `job_runtime` 中），通过**一致性哈希（Consistent Hash）**按流名称把所有待合并的流均匀分摊到集群中的各台 Compactor 上，天然避免多节点抢占同一个流导致的分布式锁冲突。

### 1. 四种精细合并策略与“开放小时留尾”防写放大法则

Compactor 并非无脑把所有小文件揉成一团，而是针对不同信号与时间状态设计了四种专门的合并策略：

| 合并策略 | 适用场景 | 核心算法行为 |
| :--- | :--- | :--- |
| **`size_bounded`** | 通用 Logs / Traces / RUM | 按原始大小上限（`ZO_COMPACT_MAX_FILE_SIZE`，默认 **2,048 MB**）、压缩大小上限与单组最大文件数（`ZO_COMPACT_MAX_GROUP_FILES`，默认 **10,000**）将小文件打包成规整大文件 |
| **`metrics_open_hour`** | 指标的**当前活跃小时** | 增量合并已经凑满目标大小的分组，保留尾部尚未凑满的零碎文件等后续新数据到来，避免活跃小时内反复重写 |
| **`metrics_closed_hour`** | 指标的**已封口历史小时** | 对整个小时的所有指标文件执行最终全局排序合并（若输入文件组超过 `ZO_COMPACT_METRICS_MAX_GROUPS` 默认 100 组，先按序列哈希预合并），将列存压缩比压榨到极致 |
| **`downsampling`** | 长周期历史指标 | 按预设时间粒度（如 1 分钟、10 分钟、1 小时）对封口指标做预聚合降采样，加速 30 天/90 天趋势图 |

其中，`size_bounded` 策略里藏着一条极为讲究的**防写放大法则**：
- 当一个时间分区还处于持续写入的**“开放小时（`is_incremental == true`）”**时，以目标阈值 256 MB 为例（说明性示例；生产默认上限 `ZO_COMPACT_MAX_FILE_SIZE=2048 MB`），当前扫描到 5 个小文件，前 3 个刚好凑满阈值打包合并；剩下末尾 2 个小文件总共才 40 MB。
- 朴素合并器会把这 40 MB 也合一下，5 分钟后再来 30 MB 又合一下，一小时内反复重写十几次；
- OpenObserve 的 `size_bounded` 策略在开放小时下**故意不合并末尾未凑满阈值的余数文件**，把它们留给下一轮新文件凑齐后再一次性合完；只有等这个小时彻底封口变成历史分区（`is_incremental == false`）后，才把末尾余数收口整理（若此后仍有迟到数据写入已封口小时，后台 `old_data` 巡检任务会再次触发补合并）。仅仅这一个状态判断，就能显著降低活跃时段的 Compaction 写放大。

此外，在合并生成新大文件的同时，Compactor 会顺手完成两件高价值工作：
1. 重建更紧凑的 **32 字节转置 `.bf` 布隆过滤器**（每 256 个文件打包成一个转置 `.bf`）与 **Tantivy `.puffin` 倒排索引**（构建线程池严格受 `ZO_COMPACT_TANTIVY_BUILDER_THREAD_NUM × ZO_FILE_MERGE_THREAD_NUM` 限制，防止多线程堆碎片打爆 RSS）；
2. 对流量较小的流执行 **`dynamic_partition` 动态按日合并**，自动把连续多天日均体积小于 `ZO_COMPACT_MAX_FILE_SIZE` 的流从小时分区合并为天分区，大幅减少 S3 文件总数和 `file_list` 表行数。

### 2. 两阶段安全延迟删除（Retention & Compaction Cleanup）

无论是数据超过保留天数（支持在每个流的设置中独立配置 `data_retention`，未设置时回落到全局默认 `ZO_COMPACT_DATA_RETENTION_DAYS`，且 `v0.93.0` 支持按信号指定如 `30,logs:21,metrics:180`），还是小文件已经被合并成了新大文件，OpenObserve 绝不直接物理删除 S3 文件，而是严格执行**两阶段安全删除状态机**：

```text
  阶段一：逻辑摘除 (每 3600s 巡检一次)
  ├── 0. 零 DB 查内存统计缓存: 若流最老数据未过期, 直接跳过!
  ├── 1. 支持按 ZO_COMPACT_RETENTION_ALLOWED_HOURS 仅在低峰时段运行
  └── 2. 事务内: 从 file_list 移除 -> 写入 file_list_deleted 队列
         (同步将伴生 .bf 标记写入 bloom_files_deleted)
                      |
                      v  宽限期: ZO_COMPACT_DELETE_FILES_DELAY_MINUTES
                         (默认 120 分钟 >> 查询超时 ZO_QUERY_TIMEOUT)
                      |
  阶段二：物理清理 (drain_deleted_files 分批执行)
  └── 仅清理超宽限期记录 -> 批量 S3 DELETE -> 清理待删队列记录
```

除了延迟删除，Compactor 自身还维护了一套完整的**容错任务状态机**：
- 每个合并任务写入元数据任务表并记录开始时间，若某台 Compactor 节点在合并中途意外 OOM 或被 K8s 驱逐，只要任务运行时间超过 `ZO_COMPACT_JOB_RUN_TIMEOUT`（默认 **600 秒**），调度器会自动将其标记为失败并重新分配给健康节点重试；
- 合并过程默认将新生成的 Parquet 暂存在本地临时目录（`ZO_COMPACT_MERGE_OUTPUT=disk`），避免大文件归并时把进程堆内存撑爆；上传 S3 并原子提交 `file_list` 成功后，合并进度偏移量会定期通过 `ZO_COMPACT_SYNC_TO_DB_INTERVAL`（默认 600 秒）以及优雅停机钩子持久化到数据库，保证重启后不重复扫描已整理完的历史分区。

这套机制一箭双雕：既确保任何正在执行的 10 分钟长查询绝对不会读到半路遭遇 S3 `404 Not Found`，又通过内存统计快路径和低峰时段限流，防止 Retention 扫描与白天在线排障争抢 PostgreSQL 元数据库连接池。

---

## 四、多级缓存体系：如何用本地盘吃掉 80%–95% 的热点流量？

可观测性查询遵循极其陡峭的**二八定律（甚至一九定律）**：**超过 90% 的日常查询和仪表盘刷新，全部集中在最近 1 小时到 24 小时的热数据上**。如果在对象存储之上叠加一套精准的多级缓存，就能以极小的本地临时盘成本，换取媲美本地 SSD 数据库的日常排障延迟。

OpenObserve 在 `Role::Querier` 节点上构建了三层递进式缓存体系：

### 1. 第一层：极轻量元数据与索引 Footer 缓存（常驻内存）

Parquet 的 Footer（几 KB 到几十 KB）、Tantivy `.puffin` 的目录页脚、以及高频访问的 `.bf` 布隆过滤器块体积极小但访问极其频繁。将它们常驻在 Querier 内存中，可以让四级剪枝漏斗的前三级几乎全部在**微秒级内存命中**，零网络开销。

### 2. 可选 L1.5 层：内存文件数据缓存（`ZO_MEMORY_CACHE_*`，默认关闭）

在本地磁盘缓存之上，OpenObserve 还提供了把完整下载的 Parquet 数据文件缓存在 RAM 中的可选内存层。但请注意：**生产环境默认关闭**（`ZO_MEMORY_CACHE_ENABLED=false`），因为它会与 DataFusion 执行内存池和操作系统 Page Cache 争抢物理内存。通常只有在内存极度宽裕（例如单节点 128 GB+ RAM 且无高速本地 NVMe 盘）的特殊拓扑下才建议开启，并通过 **`ZO_MEMORY_RATIO_FILE_MEMORY_CACHE`**（默认 `50`%）严格约束配额。

### 3. 主力 L2 层：本地 NVMe / SSD 磁盘数据缓存（`ZO_DISK_CACHE_*`，默认开启）

OpenObserve 默认**开启本地磁盘缓存**（`ZO_DISK_CACHE_ENABLED=true`），并且默认选用专为时序/日志优化的 **`time_lru`** 淘汰策略（`ZO_DISK_CACHE_STRATEGY=time_lru`）：
- **自动容量规划**：`ZO_DISK_CACHE_MAX_SIZE=0`（默认）时，自动取本地挂载卷可用空间的 **50%** 且上限 **500 GB**，留足安全余量防写满宿主机磁盘；单台机器挂载多块高速 NVMe 盘时，还可通过 `ZO_DISK_CACHE_MULTI_DIR=dir1,dir2,dir3` 按文件哈希将不同文件分散存放在多块本地盘上（提升多盘并发 IOPS，即每秒磁盘读写次数）。
- **防大查询击穿与防冷数据污染**：
  - `ZO_DISK_CACHE_SKIP_SIZE`（默认最大缓存容量的 50%）：如果某条巨型全表查询一次需要扫描的总文件体积超过阈值，自动绕过磁盘缓存直读 S3，避免一条大查询把全节点热缓存洗空；
  - `ZO_DISK_CACHE_MAX_AGE_DAYS`（默认 0 不限，生产推荐按热查询窗口设为 `7` 或 `14`）：超过指定天数的陈旧历史文件直接从 S3 读取，不写入本地磁盘缓存，保护热数据不被偶发历史审计污染。
- **后台增量 GC**：每隔 `ZO_DISK_CACHE_GC_INTERVAL=60` 秒巡检，水位超限时按 `ZO_DISK_CACHE_RELEASE_SIZE`（默认 10%）批量温和淘汰，不卡顿前台查询。

### 4. 缓存命中率的倍增器：一致性哈希路由

如果集群里有 10 台 Querier，每次查询随机把文件分给任意一台节点，那同一个热点 Parquet 文件就会被 10 台节点各自从 S3 重复下载 10 份，缓存有效容量缩水 10 倍！

OpenObserve 的分布式查询 Leader 默认按 **`ZO_FEATURE_QUERY_PARTITION_STRATEGY=file_hash`**（基于文件 ID 的一致性哈希）将候选文件清单分发给 Querier 池——同一个热点文件只要集群拓扑不变，就会稳定路由到同一台 Querier 节点。这使得 10 台 Querier 的本地磁盘缓存聚合起来形成等效 10 倍容量的分布式热缓存池；在拓扑稳定的生产集群中，日常监控大盘的本地缓存命中率通常可达 **80% 至 95%**（估算值），大幅压低查询延迟与 S3 GET 请求费。

---

## 五、嵌入式 VRL 沙箱、QuickJS 与维表富化流水线

在传统 ELK 架构里，想要把一条杂乱的 Nginx（主流开源 Web 反向代理服务器）访问日志解析成结构化字段、把里面的手机号做掩码脱敏、把噪音健康检查日志直接丢弃、再根据客户端 IP 补全城市与运营商信息，你不得不额外部署并维护一套沉重的 Logstash 或分布在全球几百台机器上的 Vector 配置文件——每次改一行脱敏规则都要走一遍漫长的 CI/CD（持续集成与持续发布）流程。

OpenObserve 直接在服务端内置了可视化编排的 **Pipelines（数据处理流水线）**，支持三种执行时机：
1. **实时写入流水线（Real-time Pipeline）**：在数据进入 Ingester 落盘 WAL 之前执行，支持过滤丢弃无用噪音日志（直接省下 S3 存储费！）、字段提取、敏感信息脱敏、动态路由到不同目标流；
2. **查询期动态转换（Query Function）**：通过 `transform_udf` 在 SQL 查询返回结果前按需转换，适合不想重新刷历史数据的临时字段加工；
3. **定时派生流流水线（Scheduled Pipeline → Derived Stream）**：由 `Scheduler` 定期执行一段 SQL 聚合查询，把结果写入一张新的轻量级派生流（例如每分钟把原始 100 万条访问日志汇总成 200 条按接口聚合的汇总指标表，长期保留一年）。

### 双脚本引擎与严密的多租户 VRL 安全沙箱

流水线支持两种脚本引擎：**VRL（Vector Remap Language，首选推荐：编译期完成语法与类型检查，运行时在 Rust 进程内直接解释执行编译后的 AST，每条记录仅需在 JSON 与 VRL `Value` 间做轻量内存转换，省去跨进程 RPC 开销）** 与 **嵌入式 QuickJS（满足熟悉 JavaScript 的研发，受 `js_function_max_execution_time_secs` 执行超时保护）**。

这里有一个极易被忽视、却体现顶级安全工程素养的细节：**既然普通租户工程师可以在 Web UI（网页控制台）上自由编写 VRL 脚本并由 OpenObserve 服务端实时编译执行，如果攻击者写一段 VRL 调用 `http_request("http://169.254.169.254/latest/meta-data/")` 发起云元数据 SSRF（服务端请求伪造，诱导服务端探测内网敏感地址）攻击，或者调用 `get_env_var("ZO_META_POSTGRES_DSN")`（DSN 即数据库连接串）窃取数据库密码怎么办？**

OpenObserve 在 VRL 编译期硬编码了一道**不可绕过的安全沙箱黑名单（`DENIED_VRL_FUNCTIONS`）**，从语法树阶段直接彻底封禁所有高危能力：
- 禁止网络探测与 SSRF：`http_request`、`dns_lookup`、`reverse_dns`；
- 禁止窥探宿主机环境：`get_env_var`、`get_hostname`；
- 禁止读取宿主机任意文件：`parse_proto`、`encode_proto`、`validate_json_schema`，以及任何允许传入宿主机文件路径的命名参数（如 `parse_groks` 的 `alias_sources`、`parse_etld` 的 `psl`）。

同时，为了满足合法的业务富化需求，OpenObserve 提供了安全的**维表机制（Enrichment Tables）**：包括全局内置的 MaxMind GeoIP（主流 IP 地理位置库，`GLOBAL_ENRICHMENT_TABLES`）以及租户自行上传的 CSV（逗号分隔纯文本表格）/流式维表（如 CMDB 主机归属表、错误码映射表）。VRL 脚本只需一行 `get_enrichment_table_record(...)` 就能在微秒内完成安全内存查表富化。

---

## 六、统一告警引擎：实时告警 vs 定时告警

告警是可观测性闭环的最后一环。传统“三烟囱”方案里，日志告警靠 ElastAlert（Elasticsearch 告警工具）、指标告警靠 Prometheus Alertmanager（Prometheus 官方告警路由与降噪组件）、链路告警又是一套规则，值班人员每天被三套互不相通的告警渠道轰炸。

OpenObserve 用同一套 `Alert` 数据模型统一覆盖 Logs、Metrics 和 Traces，并通过核心开关 `is_real_time: bool` 优雅地拆分成两条互补的执行路径：

| 对比维度 | 实时告警（`is_real_time = true`） | 定时告警（`is_real_time = false`） |
| :--- | :--- | :--- |
| 执行节点 | `Role::Ingester`（直接嵌在写入热路径） | `Role::Scheduler` + `Role::Querier (Background)` |
| 触发机制 | 每批数据入库时在各自 Ingester 内存逐行匹配过滤条件（仅支持单条记录谓词，不做跨节点窗口聚合），命中即刻触发 | 调度器按周期（如每 1 分钟）向后台 Querier 发起 SQL 或 PromQL 窗口聚合查询，比对阈值 |
| 触发延迟 | **毫秒级至秒级**（零定时轮询空窗） | 分钟级（取决于评估周期与时间窗口） |
| 查询额外开销 | 几乎为零（复用写入热路径，不回扫 S3） | 隔离在 `Background` 节点池，绝不拖慢人工排障 |
| 典型场景 | 核心支付网关抛出致命异常关键字、安全入侵审计事件、核心进程 OOM 关键字 | 过去 5 分钟 5xx 错误率超过 1%、P99 延迟连续 3 个周期超 500 ms、多流复合条件告警（Composite Alerts） |

在告警触发之后，告警与事件治理引擎还完整内建了生产级值班防骚扰能力：
- **分布式租约防重复触发（Leases）**：多台 Scheduler 高可用部署时，通过分布式租约确保同一条定时告警在同一个评估周期内只执行一次、只发一条通知；
- **静默窗口与维护期（Silence & Downtimes）**：防止故障持续期间每分钟连发 60 条重复短信轰炸值班手机；
- **自动恢复通知（Auto-Recovery）**：当错误率回落至阈值以下时，自动发出“已恢复”通知闭环；
- **事件聚合升级（Incidents）**：将同一根因引发的多条关联告警聚合成单一 Incident 工单，通过内置模板引擎一键推送至 Slack、PagerDuty、Opsgenie、Teams、钉钉、飞书、Email、Webhook（HTTP 事件回调接口）或 AWS SNS（云消息推送服务）。

---

## 七、小结与下一篇预告

读完前 6 篇（第 0 篇至第 5 篇），你已经从第一性原理到内核算法，完整掌握了 OpenObserve 的全部核心架构：
- **底层存储**：S3/GCS + 不可变 Parquet/Vortex + `file_list` 元数据目录；
- **写入引擎**：三道熔断器 + `ProcessedBatch` 并发预处理 + 分桶 Snappy/CRC32 WAL + Arrow MemTable 冻结落盘 + 热冷精确一次可见性；
- **查询引擎**：DataFusion 向量化 + 四级剪枝漏斗（32B 转置 SBBF + Tantivy Puffin + `SimpleSelectPruner`）+ Arrow Flight 分布式扇出；
- **信号统一**：Logs / Metrics（列式快路径 + 原生 PromQL）/ Traces（GenAI 富化 + ServiceGraph）/ RUM 四维合一；
- **生产治理**：防写放大 Compactor + 两阶段安全删数 + 多级缓存 + VRL 沙箱 + 实时/定时双模告警。

理论和原理全部打通了，但真正要把 OpenObserve 部署到生产环境扛住每天几 TB 的流量，或者在系统设计面试中与资深架构师正面交锋，你还需要最后一份“**实战作战手册**”：单机/HA 集群/SuperCluster 到底怎么画拓扑？十几个核心 `ZO_*` 环境变量怎么调优？遇到小文件风暴、OOM、慢查询、元数据瓶颈怎么一针见血排查？OpenObserve 与 Elasticsearch、Loki、ClickHouse、VictoriaLogs（轻量级高性能开源日志库）到底该怎么选？

最后一篇，我们奉上压轴干货：[第 6 篇：生产部署拓扑、参数调优矩阵、故障排查与十大深度架构问答](./06-production-tuning-pitfalls-and-faq.md)。
