# 附录：OpenObserve 与云原生可观测性全书术语词典

本术语词典按四大领域系统整理了全书高频出现的 **可观测性与协议、列式存储与对象存储、查询引擎与剪枝索引、OpenObserve 架构与 Rust 运行时** 核心术语。每一条均提供 **中文 + 英文原词 + 零门槛大白话解释 + 具体工程示例 + 对应章节指引**，既可作为通读全书时的随手速查手册，也可作为系统设计面试前的知识清单。

---

## 一、可观测性与采集协议术语

### 1. 可观测性三大支柱 / 四大信号（Logs / Metrics / Traces / RUM）
- **大白话解释**：从不同维度透视分布式系统内部状态的数据形态。日志（Logs）记录离散事件详情；指标（Metrics）记录随时间变化的数值趋势；链路（Traces）记录单次请求跨微服务的父子调用路径；真实用户监控（RUM）记录浏览器/移动端用户的真实体验与页面报错。
- **工程示例**：用户结账点击没反应（RUM 捕获 JS 报错与 `trace_id`）→ 网关 5xx 比例飙升（Metrics 触发告警）→ 支付服务调用 DB 耗时 3.2 秒（Traces 瀑布流定位慢 Span）→ DB 连接池耗尽堆栈（Logs 锁定根因）。
- **所在章节**：[第 0 篇](./00-why-openobserve.md)、[第 4 篇](./04-unified-logs-metrics-traces.md)。

### 2. 跨度（Span）与调用链（Trace）
- **大白话解释**：一次外部请求对应一条全局唯一的 **Trace**（由 `trace_id` 标识）；请求每经过一个微服务接口、缓存或数据库查询，就会产生一条 **Span**（包含 `span_id`、`parent_span_id`、起止时间和业务标签）。把同一 `trace_id` 的所有 Span 按父子关系拼装起来，就是链路瀑布流。
- **工程示例**：API 网关生成 `trace_id = a9f3e2b1`，调用订单服务（Span A），订单服务再调用库存服务（Span B，`parent_span_id = A`）。
- **所在章节**：[第 0 篇](./00-why-openobserve.md)、[第 4 篇](./04-unified-logs-metrics-traces.md)。

### 3. 开放遥测协议（OTLP, OpenTelemetry Protocol）
- **大白话解释**：云原生计算基金会（CNCF）推出的统一可观测性数据传输标准，支持用同一套 Protobuf/JSON 规范 over gRPC 或 HTTP 同时传输 Logs、Metrics 和 Traces，彻底终结各厂商私有采集协议割裂。
- **工程示例**：业务服务接入 OpenTelemetry SDK，统一把日志、指标、链路发往 OpenTelemetry Collector，再通过 OTLP gRPC 写入 OpenObserve。
- **所在章节**：[第 2 篇](./02-high-throughput-ingestion-and-wal.md)、[第 4 篇](./04-unified-logs-metrics-traces.md)。

### 4. Prometheus 查询语言（PromQL）与回看窗口（`lookback_delta`）
- **大白话解释**：Prometheus 发明的时间序列专用查询语言，擅长处理计数器重启（Counter Reset）、滑动速率计算（`rate`）和多维标签向量运算。`lookback_delta`（默认 5 分钟）指在某个查询时间点没有精确对齐的采样点时，引擎最多向前追溯 5 分钟取最近有效值。
- **工程示例**：`sum(rate(http_requests_total{status=~"5.."}[5m])) by (service)` 计算过去 5 分钟各微服务每秒 5xx 报错速率。
- **所在章节**：[第 4 篇](./04-unified-logs-metrics-traces.md)。

### 5. 高基数爆炸（High Cardinality Explosion）
- **大白话解释**：在监控指标中，标签值组合的总数称为“基数”。如果把取值数百万甚至上千万的字段（如 `user_id`、`request_id`）设为指标标签，传统内存型 TSDB（如 Prometheus）会因内存倒排索引暴涨而瞬间 OOM。OpenObserve 基于 S3 列存 Parquet，不在内存常驻全量序列索引，写入与存储侧对高基数宽容得多（但查询侧 PromQL 仍需在 Querier 内存中物化命中的序列，受 `metrics_max_series_response` 等上限保护）。
- **工程示例**：指标 `api_latency` 若加上 `user_id`（500 万用户），时间序列数量会瞬间暴增 500 万倍。
- **所在章节**：[第 4 篇](./04-unified-logs-metrics-traces.md)、[第 6 篇](./06-production-tuning-pitfalls-and-faq.md)。

### 6. 真实用户监控（RUM, Real User Monitoring）与会话回放（Session Replay）
- **大白话解释**：在前端网页或移动 App 中采集真实用户的页面加载指标（Web Vitals：LCP/INP/CLS）、前端报错与 DOM 操作录屏，并通过 W3C `traceparent` 请求头与后端 Traces 打通。
- **工程示例**：排查“某用户反馈结算按钮点了没反应”，直接回放其操作录像并一键跳转对应后端 `trace_id`。
- **所在章节**：[第 4 篇](./04-unified-logs-metrics-traces.md)。

### 7. 服务拓扑图（Service Graph）与 RED 指标
- **大白话解释**：通过分析 Traces 里父子 Span 的上下游关系，自动绘制出的微服务调用依赖图；RED 代表面向请求服务的三大黄金指标：**Rate（请求速率）、Errors（错误率）、Duration（耗时分布）**。
- **工程示例**：老旧服务未埋点 Prometheus 指标，只要接入 OTLP Trace，OpenObserve 后台任务即可自动推导出该服务的拓扑与 RED 趋势图。
- **所在章节**：[第 4 篇](./04-unified-logs-metrics-traces.md)。

### 8. 向量重映射语言（VRL, Vector Remap Language）
- **大白话解释**：专为日志清洗设计的强类型、内存安全、高性能 Rust 生态脚本语言，用于在入库前或查询时做字段解析、脱敏、丢弃噪音与维表富化。OpenObserve 在编译期通过安全黑名单彻底封禁了网络请求与环境变量读取等高危函数。
- **工程示例**：在 VRL 写入流水线中调用 `parse_json!(.message)` 拆分日志并用正则掩码隐藏用户手机号。
- **所在章节**：[第 5 篇](./05-compaction-caching-and-tradeoffs.md)、[第 6 篇](./06-production-tuning-pitfalls-and-faq.md)。

---

## 二、列式存储与对象存储术语

### 9. 存算分离（Separation of Storage and Compute）
- **大白话解释**：将持久化数据统一托管在共享对象存储（S3/GCS/MinIO），计算节点（Querier/Router/Compactor）自身尽量无状态。存储容量与计算算力可以完全独立按需扩缩，扩缩容无需数据搬迁（Rebalance）。
- **工程示例**：将日志保留期从 30 天延长到 365 天，只需增加 S3 存储费，一台计算节点都不用加。
- **所在章节**：[第 0 篇](./00-why-openobserve.md)、[第 1 篇](./01-stateless-s3-and-parquet-storage.md)。

### 10. 列式存储（Columnar Storage）与 Apache Parquet
- **大白话解释**：与传统数据库“一行紧挨一行”的行存相反，列式存储把同一列的所有值紧密存放在一起。**Apache Parquet** 是大数据与云原生领域的事实标准列式文件格式，按 Row Group → Column Chunk → Page 分层组织，末尾附带 Footer 元数据与 Min/Max 统计。
- **工程示例**：1 GB 原始 JSON 日志经 Parquet 去除重复键名、字典编码、游程编码（RLE）、差值编码（Delta）叠加 Zstd 压缩后，通常缩减至 50 MB 至 70 MB（15× 至 20× 压缩）。
- **所在章节**：[第 1 篇](./01-stateless-s3-and-parquet-storage.md)。

### 11. 新一代列存格式（Vortex）
- **大白话解释**：比 Parquet 更现代的开源列式存储格式，采用递归轻量编码（如 BtrBlocks、Pco/Alp 数值压缩、FSST 字符串压缩）并原生支持延迟物化（Late Materialization），随机按行号读取比传统 Parquet 快数倍。OpenObserve 已将其纳入可选列存格式（`ZO_VORTEX_COMPRESSION=o2`）。
- **工程示例**：经 Tantivy 倒排索引筛出某文件里的 5 个行号后，Vortex 可以近乎零冗余解压直接精准提取这 5 行。
- **所在章节**：[第 1 篇](./01-stateless-s3-and-parquet-storage.md)。

### 12. 预写式日志（WAL, Write-Ahead Log）
- **大白话解释**：源自数据库的经典防丢机制——数据先以纯顺序追加的方式写入本地磁盘日志保底，再写入内存结构。即使进程崩溃，重启后回放 WAL 即可找回所有未上传 S3 的数据。OpenObserve 的 WAL 采用 `[4B CRC32][4B Length][Snappy Frame]` 紧凑帧布局。
- **工程示例**：Ingester 收到日志后，在几毫秒内完成本地 WAL 追加与 MemTable 写入即返回 `200 OK`，与慢速 S3 上传彻底解耦。
- **所在章节**：[第 2 篇](./02-high-throughput-ingestion-and-wal.md)、[第 6 篇](./06-production-tuning-pitfalls-and-faq.md)。

### 13. 活跃内存表（MemTable）与冻结只读表（Immutable）
- **大白话解释**：源自 LSM-Tree 的双阶段内存缓冲设计。活跃 `MemTable` 承接并发写入与实时热查询；达到大小阈值或时间 TTL 后，微秒级瞬间冻结为只读 `Immutable` 交由后台异步编码成 Parquet 落盘，同时新写入立即切往全新 `MemTable`，全程零写阻塞。
- **工程示例**：单个 MemTable 写满 128 MB 后冻结转入 `IMMUTABLES`，后台协程写完 `.tmp` 并原子 `rename` 为 `.parquet` 后才清理旧 WAL。
- **所在章节**：[第 2 篇](./02-high-throughput-ingestion-and-wal.md)。

### 14. 元数据目录（`file_list`）
- **大白话解释**：记录对象存储中所有有效 Parquet/Vortex 文件路径、精确时间范围（`min_ts`、`max_ts`）、行数、分区键和压缩体积的事务型数据库表（单机模式为 SQLite，HA 集群模式强制为 PostgreSQL）。它让查询彻底告别昂贵且缓慢的 S3 `LIST` 遍历，并支持 Compaction 原子切流。
- **工程示例**：查过去 1 小时日志时，Leader 先查 PostgreSQL `file_list` 索引，10 毫秒内从数百万历史文件中筛出命中的 12 个文件。
- **所在章节**：[第 1 篇](./01-stateless-s3-and-parquet-storage.md)、[第 6 篇](./06-production-tuning-pitfalls-and-faq.md)。

### 15. 后台合并整理（Compaction）与写放大（Write Amplification）
- **大白话解释**：Compaction 是后台把 Ingester 刷出的零散小 Parquet 文件合并成规整大文件（默认原始大小上限 2,048 MB）、顺手重建索引和做指标降采样的过程；写放大指同一份数据因反复合并被多次重写的倍数。OpenObserve 在“开放小时”故意不合并末尾余数文件，大幅压低写放大。
- **工程示例**：把某小时内的 40 个 5 MB 小文件合并成 1 个 180 MB 大文件，后续查询的 S3 请求数直降 40 倍。
- **所在章节**：[第 5 篇](./05-compaction-caching-and-tradeoffs.md)。

### 16. 两阶段安全延迟删除（Two-Phase Deletion / Grace Period）
- **大白话解释**：删除过期或已合并的旧 S3 文件时，绝不一步物理 `DELETE`（否则正在读该文件的并发查询会报 404）；而是先从活跃 `file_list` 逻辑摘除并移入 `file_list_deleted`，等待默认 120 分钟（`ZO_COMPACT_DELETE_FILES_DELAY_MINUTES`）宽限期后再执行物理删除。
- **工程示例**：即使某条长查询耗时 10 分钟，在 120 分钟宽限期内其引用的旧 Parquet 文件绝不会被物理删掉。
- **所在章节**：[第 5 篇](./05-compaction-caching-and-tradeoffs.md)。

---

## 三、查询引擎与剪枝索引术语

### 17. Apache Arrow 与 `RecordBatch`
- **大白话解释**：跨语言的**内存列式数据标准**，同一列数据在内存中紧密连续排列，极度契合现代 CPU 缓存与 SIMD 指令。`RecordBatch` 是 Arrow 中最基本的数据处理单元（附带 Schema 与多列内存数组，例如每批 8,192 行）。
- **工程示例**：OpenObserve 从 Ingester MemTable 到 DataFusion 计算全程共用 `RecordBatch`，集群间通过 Arrow Flight 以轻量 Arrow IPC 帧直接流式传输，免去昂贵的行列转换与 JSON 编解码。
- **所在章节**：[第 2 篇](./02-high-throughput-ingestion-and-wal.md)、[第 3 篇](./03-datafusion-query-and-pruning.md)。

### 18. 向量化执行（Vectorized Execution）与 SIMD
- **大白话解释**：不像传统数据库逐行循环处理，而是每次把一整列数组送入 CPU，利用 **SIMD（单指令多数据）** 硬件指令一条指令同时计算 8 个或 16 个值，分析吞吐比逐行执行高一个数量级。
- **工程示例**：过滤 `status >= 500` 时，一条 AVX2 指令并行比对 8 个 32 位状态码整数。
- **所在章节**：[第 3 篇](./03-datafusion-query-and-pruning.md)。

### 19. Apache DataFusion
- **大白话解释**：Rust 生态最强大的嵌入式高性能 SQL 查询引擎，提供完整的 SQL 解析、逻辑优化（谓词下推、投影裁剪）、物理计划优化、内存池控制与向量化执行算子。OpenObserve 深度嵌入 DataFusion 作为统一查询大脑。
- **工程示例**：通过 `SearchContextBuilder` 注入自定义优化规则、`match_all` 占位重写 UDF 和 `fair`/`greedy` 内存池。
- **所在章节**：[第 3 篇](./03-datafusion-query-and-pruning.md)。

### 20. 投影裁剪（Projection Pushdown）与谓词下推（Predicate Pushdown）
- **大白话解释**：列式查询的两大省流神技。“投影裁剪”指只从 Parquet 文件中下载并解压 SQL `SELECT`/`WHERE` 实际用到的那几列；“谓词下推”指把 `WHERE` 过滤条件尽可能推到最底层文件读取器，利用 RowGroup Min/Max 统计直接跳过无关数据块。
- **工程示例**：宽表有 100 列，SQL 只查 `service` 和 `status`，投影裁剪让引擎直接跳过其余 98 列，网络流量直降 95%+。
- **所在章节**：[第 1 篇](./01-stateless-s3-and-parquet-storage.md)、[第 3 篇](./03-datafusion-query-and-pruning.md)。

### 21. 转置分块布隆过滤器（Transposed SBBF, `.bf`）
- **大白话解释**：布隆过滤器是一种极小位图结构，用于回答“某高基数值一定不在还是可能在此文件中”（零漏判、默认 1% 误判率）。OpenObserve 自研的 32 字节（8 个 `u32`）SBBF 将最多 256 个文件的位图按 Block 行**矩阵转置**打包进同一个 `.bf` 文件。
- **工程示例**：查 `trace_id = 'a9f3e2...'` 时，只需向 S3 发起 **1 次 8 KB HTTP Range GET**，微秒级在内存扫完并淘汰 256 个文件中的 255 个无关文件。
- **所在章节**：[第 3 篇](./03-datafusion-query-and-pruning.md)。

### 22. Tantivy 与 Iceberg Puffin 单文件容器（`.puffin`）
- **大白话解释**：**Tantivy** 是 Rust 编写的高性能全文倒排索引引擎（可理解为 Rust 版 Lucene）；**Puffin** 是 Apache Iceberg 定义的单文件容器格式。OpenObserve 将 Tantivy 的十几个零碎索引文件打包进单个 `.puffin` 文件存入 S3，查询时按需通过 Range GET 只读目标关键词对应的词典页和倒排片段。
- **工程示例**：对 `message` 字段开启全文索引后，执行 `WHERE match_all('connection reset')` 直接通过 `.puffin` 锁定精确命中行号（`doc_id`）。
- **所在章节**：[第 3 篇](./03-datafusion-query-and-pruning.md)。

### 23. Top-N 提前终止剪枝器（`SimpleSelectPruner`）
- **大白话解释**：针对日志排障最高频的 `ORDER BY _timestamp DESC LIMIT N` 查询，按时间倒序逐组扫描 Tantivy 索引；一旦当前收集到的候选中、时间戳严格大于所有剩余历史文件组最大上界的记录数达到 `N`，立即终止扫描剩余全部历史文件。
- **工程示例**：查过去 7 天包含 `timeout` 的最新 100 条日志，扫完最近 2 小时就已凑齐 100 条，直接跳过其余 166 小时的几千个文件。
- **所在章节**：[第 3 篇](./03-datafusion-query-and-pruning.md)。

### 24. Arrow Flight 与分布式扇出汇聚（Scatter-Gather）
- **大白话解释**：**Arrow Flight** 是构建在 HTTP/2 gRPC 之上的高性能列式数据传输协议。**Scatter-Gather** 指 Leader 节点把裁剪后的文件列表分片并发派发（Scatter）给多台 Querier 和 Ingester 并行执行局部过滤与第一阶段聚合，再通过 Arrow Flight 流式汇总（Gather）中间 `RecordBatch` 做最终归并。
- **工程示例**：10 台 Querier 各自扫描 40 个文件算出局部 `GROUP BY` 计数，仅回传几 KB 列式结果给 Leader 汇总。
- **所在章节**：[第 3 篇](./03-datafusion-query-and-pruning.md)。

---

## 四、OpenObserve 架构与 Rust 运行时术语

### 25. 单二进制多角色（Single Binary, Multi-Role）与工作负载分组（`RoleGroup`）
- **大白话解释**：OpenObserve 将 `all`、`router`、`ingester`、`querier`、`compactor`、`scheduler`、`flattencompactor` 全部编译进同一个二进制文件，通过 `ZO_NODE_ROLE` 灵活拆分部署；同时通过 `ZO_NODE_ROLE_GROUP` 将 Querier 分为 `interactive`（高优前台排障）与 `background`（低优后台告警/导出）物理隔离。
- **工程示例**：定时告警扫描过去 30 天日志只跑在 `background` Querier 上，绝不卡顿值班人员的 `interactive` 仪表盘。
- **所在章节**：[第 0 篇](./00-why-openobserve.md)、[第 6 篇](./06-production-tuning-pitfalls-and-faq.md)。

### 26. 超级集群联邦（SuperCluster，企业版特性）
- **大白话解释**：OpenObserve 面向跨地域合规与 PB 级规模的 Leader-Follower 多集群联邦架构。各区域集群就近读写本地 S3，顶层 SuperCluster Leader 通过 gRPC/Flight 将跨区查询扇出至各 Follower 并在本地聚合后返回单一全局视图。
- **工程示例**：欧盟与北美数据各自留存本地 S3 满足 GDPR 合规，总部安全团队通过 SuperCluster Leader 一键全局审计。
- **所在章节**：[第 6 篇](./06-production-tuning-pitfalls-and-faq.md)。

### 27. 熔断器（Circuit Breaker）与反压（Backpressure）
- **大白话解释**：写入节点的自我保护红线。当进程 RSS、MemTable 占用字节或本地磁盘使用率逼近阈值时，Ingester 主动返回 `HTTP 503 Service Unavailable`，迫使上游采集器（Fluent Bit / Vector）在本地退避重试，避免节点 OOM 崩溃引发集群雪崩。
- **工程示例**：业务死循环狂打日志瞬间暴涨 50 倍时，MemTable 配额熔断器触发 503 保护集群存活。
- **所在章节**：[第 2 篇](./02-high-throughput-ingestion-and-wal.md)。

### 28. Tokio 多 Runtime 物理隔离与 16 MiB 线程栈
- **大白话解释**：Tokio 是 Rust 最主流的异步运行时（类似 Go 的 goroutine 调度器）。OpenObserve 在进程内显式拆出 `main_runtime`、`job_runtime`、`grpc_runtime`、`datafusion_runtime`、`tantivy_build` 和可选 `wal-runtime` 6 个隔离运行时，并将线程栈统一放大至 16 MiB，彻底防止 CPU 密集计算或磁盘抖动饿死网络心跳，同时防止深度 SQL AST 递归栈溢出。
- **工程示例**：哪怕 `datafusion_runtime` 被重型聚合打满 100% CPU，`main_runtime` 上的 HTTP 健康检查探针依然毫秒级响应。
- **所在章节**：[第 0 篇](./00-why-openobserve.md)。

### 29. 时间感知缓存淘汰（`time_lru`）与一致性哈希路由
- **大白话解释**：`time_lru` 是 OpenObserve 本地磁盘缓存默认策略，结合文件数据时间戳与访问热度淘汰冷数据，防止偶发历史冷查洗空近期热缓存；配合 Leader 默认按 `ZO_FEATURE_QUERY_PARTITION_STRATEGY=file_hash` 做一致性哈希路由，让同一热点文件在拓扑稳定时始终命中同一台 Querier，将多台节点本地盘聚合成 N 倍容量的分布式热缓存池。
- **工程示例**：10 台各挂 200 GB NVMe 的 Querier 经一致性哈希路由后，等效拥有 2 TB 不重复的热点缓存，拓扑稳定时日常大盘命中率通常可达 80%–95%。
- **所在章节**：[第 5 篇](./05-compaction-caching-and-tradeoffs.md)。

### 30. 全局内存分配器（`jemalloc` / `mimalloc`）与 `shrink_to` 防峰值记忆
- **大白话解释**：生产构建用 `jemalloc` 或 `mimalloc` 替换系统默认 glibc `malloc`，大幅降低高并发多线程内存锁竞争与碎片；在复用字节缓冲区（如 WAL Writer）时调用 `buffer.shrink_to(SOFT_MAX_BUFFER_LEN)`，防止偶发单个超大请求把缓冲区容量永久撑大造成隐性内存泄漏。
- **工程示例**：配合固定线程数的 `tantivy_build` 运行时，将建索引产生的临时内存碎片限制在少数几个复用 arena 中，显著压低进程常驻内存（RSS）峰值。
- **所在章节**：[第 0 篇](./00-why-openobserve.md)、[第 2 篇](./02-high-throughput-ingestion-and-wal.md)。
