# OpenObserve 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [openobserve-study-guide-zh-CN.epub](openobserve-study-guide-zh-CN.epub)。

## 目录

- [OpenObserve 深度解析：原理博客、核心源码导读与术语表](#part-0)
- [第 1 章：统一可观测性架构与多 Runtime 启动流](#part-1)
- [第 2 章：写入链路、本地 WAL 与 Parquet 刷盘流水线](#part-2)
- [第 3 章：DataFusion 查询引擎、SQL/PromQL 与分布式执行](#part-3)
- [第 4 章：索引、布隆过滤器与后台 Compaction](#part-4)
- [第 5 章：Metrics、Traces、告警与 VRL 流水线的统一底座](#part-5)
- [第 6 章：架构权衡与 Rust 工程启示](#part-6)
- [附录：Rust 与可观测性 / OLAP 大白话术语表](#part-7)

---

<a id="part-0"></a>

## OpenObserve 深度解析：原理博客、核心源码导读与术语表

这是一套面向后端工程师、可观测性平台开发者与 Rust 系统学习者的 **OpenObserve 深度研读指南**。全书基于克隆到本地的 OpenObserve `v0.93.0`（Rust Edition 2024，42 个 Cargo workspace crate）真实源码编写，每一处架构论断、模块路径与核心代码片段都与仓库源码一一对应。

OpenObserve 的核心命题非常直接：**用一套以对象存储（S3/GCS/Azure Blob）为单一事实源、Apache Arrow/Parquet（及新一代列存 Vortex）为物理格式、Apache DataFusion 为统一查询引擎、Tantivy + Split-Block Bloom Filter 为旁路索引的 Rust 系统，把传统上必须拆成 3~4 套集群来运维的 Logs、Metrics、Traces、Profiles 与实时告警/流水线收拢进同一个无状态计算底座。**

---

## 阅读路线图

建议按顺序通读，每一章都先用通俗中文讲透背景动机、核心机制与完整数据流，再结合真实源码逐行剖析关键实现：

| 章节 | 文件 | 核心主题 | 建议前置知识 |
| :--- | :--- | :--- | :--- |
| 第 1 章 | [01-architecture-and-unified-observability.md](./01-architecture-and-unified-observability.md) | 统一可观测性背景、存算分离架构、节点角色与多 Runtime 启动流 | 基础分布式系统概念 |
| 第 2 章 | [02-ingestion-wal-and-parquet-pipeline.md](./02-ingestion-wal-and-parquet-pipeline.md) | 写入协议入口、本地 WAL + MemTable 缓冲、Schema 推导与 Parquet 刷盘 | 了解 WAL 与列式存储 |
| 第 3 章 | [03-datafusion-query-engine-and-sql-promql.md](./03-datafusion-query-engine-and-sql-promql.md) | 嵌入式 DataFusion、自定义 UDF、SQL/PromQL 执行、文件剪枝与 Arrow Flight 分布式查询 | 基础 SQL 与执行计划概念 |
| 第 4 章 | [04-indexing-bloom-filters-and-compaction.md](./04-indexing-bloom-filters-and-compaction.md) | Tantivy Puffin 倒排索引、32 字节转置 SBBF 布隆过滤器、后台 Compactor 合并与数据保留删除 | 倒排索引与布隆过滤器基础 |
| 第 5 章 | [05-metrics-traces-and-alerts-pipelines.md](./05-metrics-traces-and-alerts-pipelines.md) | Metrics 列式快路径、Traces OTLP 富化、Logs 与实时/定时告警及 VRL/JS 流水线如何共享同一底座 | OpenTelemetry 与 PromQL 基础 |
| 第 6 章 | [06-architecture-tradeoffs-and-lessons-learned.md](./06-architecture-tradeoffs-and-lessons-learned.md) | 对象存储优先架构的真实代价与权衡（对比 ClickHouse / Rudis），以及可复用的 Rust 工程经验 | 读完前 5 章 |
| 附录 | [glossary.md](./glossary.md) | 全书 Rust 并发/生态术语与可观测性/OLAP 专有名词大白话词典 | 随时查阅 |

---

## 仓库目录全景图

OpenObserve `v0.93.0` 已经从早期的单体 crate 演进为一个高度模块化的 **42 个 workspace crate** 架构（定义在根目录 `Cargo.toml:249-294`）。理解这套目录划分，就能在几秒内定位任何功能：

| 目录 / Crate | 核心职责 | 对应章节 |
| :--- | :--- | :--- |
| `src/main.rs` | 进程总入口：初始化 3 大 Tokio Runtime、集群注册、gRPC/HTTP 服务与优雅停机 | 第 1 章 |
| `src/infra/` | 基础设施层：多 Runtime 定义、对象存储封装、SBBF 布隆过滤器、三级缓存、DB/NATS 抽象 | 第 1、4 章 |
| `src/config/` | 全局配置、内存预算模型、核心领域元数据结构（`Role`、`StreamType`、`Alert` 等） | 第 1、5 章 |
| `src/api/http/` & `src/api/grpc/` | 基于 Axum 0.8 的 HTTP 网关与基于 Tonic 0.14 的 gRPC / OTLP / Arrow Flight 服务端 | 第 1、2、3 章 |
| `src/api/ingest/` | Logs（JSON/OTLP/Loki/HEC/Firehose）、Metrics、Profiles、RUM 写入路由层 | 第 2、5 章 |
| `src/ingester/` & `src/wal/` | 高吞吐写入引擎：分片 Writer、Snappy+CRC32 本地 WAL、Arrow MemTable、Immutable 与 Pack 刷盘 | 第 2 章 |
| `src/schema/` | 动态 Schema 自动推导、字段数限制检查、Schema 演进与缓存同步 | 第 2 章 |
| `src/search/` & `src/search_service/` | 嵌入式 DataFusion 56 查询引擎、SQL 重写/自定义 UDF、Tantivy 剪枝、Arrow Flight 分布式 Scatter-Gather | 第 3 章 |
| `src/promql/` & `src/promql_service/` | 原生 PromQL 解析与求值引擎，直接复用底层列存与索引 | 第 3、5 章 |
| `src/tantivy_utils/` & `src/metrics_index/` | Tantivy 0.27 全文倒排索引构建器、Iceberg Puffin 容器封装与指标标签索引 | 第 4 章 |
| `src/compaction/` & `src/jobs/` | 后台 Compactor（大小受限合并、指标降采样、SBBF 构建）、数据保留与延迟物理删除任务 | 第 4 章 |
| `src/transform/` & `src/core/` | VRL 0.31 / QuickJS 流水线转换引擎、Enrichment Table、Traces OTLP 处理器与告警调度器 | 第 5 章 |

---

## OpenObserve 与主流开源方案对比

在进入源码之前，先建立一张清晰的“技术坐标图”。传统可观测性栈往往需要拼装多套系统，而内存型/本地盘型引擎则有截然不同的资源假设：

| 维度 | OpenObserve | Elasticsearch | Grafana Loki | Prometheus + Tempo | ClickHouse | Rudis（内存型 KV） |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **定位** | 统一可观测性（Logs/Metrics/Traces/Profiles） | 全文检索与日志分析 | 轻量级日志聚合 | 指标（Prom）+ 链路（Tempo）分治 | 通用高性能 OLAP | 内存键值/缓存引擎 |
| **主存储介质** | 对象存储（S3/GCS/OSS）+ 本地缓存 | 本地磁盘（Lucene 分片） | 对象存储 + 分块缓存 | 本地 TSDB（Prom）+ 对象存储（Tempo） | 本地 NVMe / 分层 S3 | 纯内存（RAM）+ AOF/RDB |
| **物理格式** | Apache Parquet / Vortex + Puffin 索引 + `.bf` | Lucene 倒排索引 + DocValues | 压缩日志 Chunk | Gorilla 压缩块 / Parquet | MergeTree 列存 Part | 内存数据结构（Hash/Skiplist） |
| **查询语言** | 标准 SQL + 原生 PromQL | Query DSL / ES\|QL | LogQL | PromQL / TraceQL | ClickHouse SQL | Redis 协议命令 |
| **典型存储成本** | 极低（列存压缩 + 按需旁路索引） | 高（全字段倒排 + 多副本） | 低（仅索引标签） | 中等（需维护两套集群） | 中低（需常驻本地盘节点） | 极高（按内存容量计费） |
| **冷查询延迟** | 百毫秒至数秒（受 S3 拉取影响） | 几十毫秒（本地热盘） | 秒级（暴力扫描 Chunk） | 毫秒级（Prom）/ 秒级（Tempo） | 几十毫秒（本地 NVMe） | 亚毫秒级（纯内存） |
| **运维复杂度** | 低（单二进制全栈或按角色水平扩缩） | 高（JVM 调优、分片均衡） | 中（需配套 Prom + Tempo） | 高（多套控制面与权限体系） | 中高（分片与副本编排） | 低（单机或主从哨兵） |

> 读完这张表，你就能抓住 OpenObserve 最核心的架构取舍：**它主动放弃了“亚毫秒级纯内存读写”和“每条数据立刻落盘全量倒排”的重资产路径，换取了对象存储级别的 10x 成本下降、极简的单二进制交付，以及 Logs/Metrics/Traces 共享同一套列存与 SQL/PromQL 引擎的统一体验。**

准备好之后，让我们从 [第 1 章：统一可观测性架构与多 Runtime 启动流](./01-architecture-and-unified-observability.md) 开始。


---

<a id="part-1"></a>

## 第 1 章：统一可观测性架构与多 Runtime 启动流

## 1.1 为什么“三栈分治”如此痛苦？

在云原生时代，任何稍微具备规模的研发团队都会被告知：可观测性有三大支柱——**Logs（日志）、Metrics（指标）、Traces（链路追踪）**，后来又加上了 **Profiles（持续性能剖析）**。

但在工程实践里，落地这三大支柱往往意味着同时运维三到四套完全不同的分布式系统：

1. **日志用 Elasticsearch / OpenSearch 或 Loki**：ES 需要精细的 JVM 堆内存调优、分片规划和昂贵的本地 SSD；Loki 虽然便宜，但只索引标签，遇到复杂全文检索或结构化聚合（如按用户 ID 统计 P99 延迟）往往力不从心。
2. **指标用 Prometheus + Thanos / Mimir / VictoriaMetrics**：使用独立的 TSDB 引擎、PromQL 语法和远程写入通道。
3. **链路用 Jaeger / Tempo**：又是一套独立的采集管线、存储格式和查询界面。

这种“三栈分治”架构在日常排障和成本治理中会带来四大痛点：

- **运维与权限割裂**：三套集群、三套升级窗口、三套 RBAC 权限与告警系统，值班工程师定位一个线上故障要在三个 UI 之间来回复制 `trace_id` 和时间戳。
- **存储成本居高不下**：Elasticsearch 对几乎所有字段默认建立倒排索引并保留多副本，原始 1 TB 日志落地后常膨胀到 2~3 TB 热盘空间。
- **扩缩容耦合**：有状态存储节点（如 ES Data Node）扩容意味着漫长的分片迁移（Rebalance），无法像无状态 Web 服务那样在几秒钟内弹性伸缩。
- **无法跨信号关联分析**：因为数据躺在不同的物理引擎里，很难直接写一条 SQL 把日志里的报错信息、链路的 Span 耗时和指标的异常波动关联起来。

OpenObserve 的破局思路可以用一句话概括：**所有可观测性信号本质上都是带时间戳（`_timestamp`）的半结构化事件流（Stream），只要统一抽象成“对象存储上的列式文件（Parquet / Vortex）+ 轻量级旁路索引”，就能用同一套无状态计算层完成写入、压缩、检索与告警。**

---

## 1.2 核心架构：无状态计算 + 对象存储 + 本地 WAL

OpenObserve 采用了典型的 **存算分离（Shared-Nothing Compute + Shared Object Storage）** 架构，其核心数据流可以清晰地分为四层：

1. **接入与路由层（Router）**：对外暴露 HTTP（Axum 0.8）与 gRPC（Tonic 0.14）接口，负责鉴权、限流、协议解码（JSON / OTLP / Prometheus Remote Write / Loki / Splunk HEC）以及查询请求的分布式编排（Scatter-Gather Leader）。
2. **高速写入缓冲层（Ingester + 本地 WAL）**：Ingester 收到数据后，**绝不直接为每一批小请求写一次 S3**（那样会产生海量小文件和高昂的 S3 PUT 费用）。相反，它先把数据异步写入本地高吞吐 **WAL（Write-Ahead Log）** 保底，同时写入内存中的 **Arrow MemTable**（支持毫秒级实时可见）；当 MemTable 达到体积或时间阈值后，冻结为 Immutable，在本地落盘为 Parquet/Pack 文件，再由后台任务批量推送到对象存储（S3/GCS/Azure Blob）并在元数据目录（`file_list`）中登记。
3. **后台整理与索引层（Compactor）**：对象存储上刚上传的 Parquet 文件通常较小（几 MB）。Compactor 在后台按时间分区持续把小文件合并成大文件（如 128 MB~512 MB），同时生成 **Tantivy 全文倒排索引（封装为 Puffin 文件）** 和 **Split-Block Bloom Filter（`.bf` 文件）**，并负责指标降采样与过期数据清理（Retention）。
4. **无状态查询层（Querier）**：Querier 不持久化任何权威数据，只维护本地内存/磁盘缓存（LRU 缓存热点 Parquet 文件和索引 Footer）。查询到来时，它通过元数据目录拿到命中的文件列表，利用时间范围、布隆过滤器和 Tantivy 索引层层剪枝，再通过嵌入式 **Apache DataFusion**（或原生 PromQL 引擎）并行读取对象存储并流式返回结果；对于尚未刷上 S3 的最近几秒热数据，查询请求会同步扇出到 Ingester 直接读取其内存 MemTable 与本地 WAL。

```
                     ┌──────────────────────────────────────────┐
                     │        Router (HTTP Axum / gRPC)         │
                     └───────────────┬────────────┬─────────────┘
                           写入路径   │            │ 查询路径 (Arrow Flight)
                                     ▼            ▼
                  ┌──────────────────────┐    ┌──────────────────────────┐
                  │      Ingester        │◄───│   Querier (Interactive   │
                  │  WAL + Arrow MemTable│热读 │       / Background)      │
                  └──────────┬───────────┘    └────────────┬─────────────┘
                   批量刷盘   │                             │ 按需拉取 + 本地缓存
                             ▼                             ▼
             ┌──────────────────────────────────────────────────────────┐
             │      对象存储 (S3 / GCS / Azure / Local FS)               │
             │   Parquet / Vortex 数据文件 + Puffin 倒排索引 + .bf 过滤   │
             └───────────────▲─────────────────────────────▲────────────┘
                             │ 读写合并与索引构建            │ 元数据目录 (file_list)
                  ┌──────────┴───────────┐    ┌────────────┴─────────────┐
                  │      Compactor       │    │  Metadata DB (PG/SQLite) │
                  │  合并 / 索引 / 过期   │    │   + NATS / Etcd 集群协调 │
                  └──────────────────────┘    └──────────────────────────┘
```

---

## 1.3 节点角色体系与工作负载隔离

OpenObserve 最具工程美感的设计之一是**单二进制多角色（Single Binary, Multi-Role）**。本地开发或中小规模部署时，启动一个 `Role::All` 进程即可开箱即用；在大型 Kubernetes 集群中，则可以通过环境变量 `ZO_NODE_ROLE` 把同一个二进制文件拆分成不同角色的 Pod 独立扩缩容。

在 `src/config/src/meta/cluster.rs:201-254` 中，可以看到全部 7 种节点角色以及非常关键的 **工作负载分组（`RoleGroup`）**：

```rust
// 文件: src/config/src/meta/cluster.rs:201-211
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, ToSchema)]
pub enum Role {
    All,              // 单机全能模式：同时承担以下所有职责
    Ingester,         // 写入节点：接收数据、写 WAL/MemTable、刷盘至对象存储
    Querier,          // 查询节点：执行 DataFusion SQL 与 PromQL 计算
    Compactor,        // 压缩节点：合并小文件、构建 Tantivy/Bloom 索引、执行 Retention
    Router,           // 路由节点：对外 API 网关与分布式查询 Leader
    #[serde(alias = "AlertManager")] // 兼容历史配置名 AlertManager
    Scheduler,        // 调度节点：定时告警评估、派生流（Derived Stream）、报表触发
    FlattenCompactor, // 专用扁平化压缩节点：处理复杂嵌套 Schema 的合并任务
}
```

紧接着在 `src/config/src/meta/cluster.rs:248-284`，OpenObserve 定义了 `RoleGroup`，用来把 **交互式查询** 和 **后台重查询** 从物理节点上彻底隔离：

```rust
// 文件: src/config/src/meta/cluster.rs:248-284
/// 将 Querier 节点划分为不同优先级组，防止重型后台任务拖垮前台仪表盘
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, Default, ToSchema)]
pub enum RoleGroup {
    #[default]
    None,        // 未分组，承接所有任务
    Interactive, // 高优先级：UI 日志检索、Dashboard、RUM、下载等人工交互查询
    Background,  // 低优先级：定时告警、报表、DerivedStream、异步 SearchJob
}

// From trait 实现：根据查询事件类型自动决定路由到哪一组 Querier
impl From<SearchEventType> for RoleGroup {
    fn from(value: SearchEventType) -> Self {
        match value {
            SearchEventType::Reports
            | SearchEventType::Alerts
            | SearchEventType::DerivedStream
            | SearchEventType::SearchJob
            | SearchEventType::TelemetryAdvisor => RoleGroup::Background,
            SearchEventType::UI
            | SearchEventType::Dashboards
            | SearchEventType::Values
            | SearchEventType::Other
            | SearchEventType::RUM
            | SearchEventType::Download
            | SearchEventType::Insights
            | SearchEventType::PublicDashboard => RoleGroup::Interactive,
        }
    }
}
```

这个设计在生产环境价值极大：当某个定时告警或异步导出任务扫描过去 30 天的海量日志时，它只会被调度到 `RoleGroup::Background` 的 Querier 池里，绝对不会把值班工程师正在看的 `RoleGroup::Interactive` 仪表盘卡死。

---

## 1.4 为什么进程里要隔离 6 个 Tokio Runtime？

很多 Rust 初学者写异步服务时，习惯用一个 `#[tokio::main]` 跑完所有逻辑。但在 OpenObserve 这种混合了高并发网络 I/O、CPU 密集型列式计算（DataFusion）、重内存分配（Tantivy 建索引）和磁盘同步（WAL fsync）的系统里，**单一 Tokio Runtime 会导致严重的线程饥饿（Starvation）**——例如几个复杂的聚合查询把 Tokio 工作线程占满，连集群心跳和 HTTP 健康检查都会超时。

打开 `src/infra/src/runtime/mod.rs:21-109`，可以看到 OpenObserve 精心隔离了 **6 个独立 Tokio Runtime**，并且把所有工作线程栈大小统一放大到了 **16 MiB**：

```rust
// 文件: src/infra/src/runtime/mod.rs:21-77
// 默认线程栈通常只有 2 MiB；深度嵌套的 SQL AST、DataFusion 物理计划和 VRL 编译器极易栈溢出，
// 因此所有 Runtime 统一配置 16 MiB 线程栈。
pub const THREAD_STACK_SIZE: usize = 16 * 1024 * 1024;

pub fn create_main_runtime() -> std::io::Result<Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .thread_name("main_runtime")
        .thread_stack_size(THREAD_STACK_SIZE)
        .enable_all()
        .build()
}

pub fn create_job_runtime() -> std::io::Result<Runtime> {
    let cfg = get_config();
    tokio::runtime::Builder::new_multi_thread()
        .thread_name("job_runtime")
        .thread_stack_size(THREAD_STACK_SIZE)
        .worker_threads(cfg.limit.job_runtime_worker_num)
        .max_blocking_threads(cfg.limit.job_runtime_blocking_worker_num)
        .enable_all()
        .build()
}

// LazyLock（Rust 标准库线程安全延迟初始化）+ Arc 实现全局共享的 DataFusion 计算池
pub static DATAFUSION_RUNTIME: Lazy<Arc<Runtime>> = Lazy::new(|| {
    Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .thread_name("datafusion_runtime")
            .thread_stack_size(THREAD_STACK_SIZE)
            .worker_threads(get_config().limit.cpu_num)
            .enable_all()
            .build()
            .unwrap(),
    )
});

// 专门给 Tantivy 索引构建准备的固定规模阻塞线程池：
// 注释揭示了一个极其硬核的内存管理细节——限制线程数能把构建索引产生的临时碎片
// 约束在少数几个复用的 jemalloc/mimalloc arena 里，避免污染整个进程的堆内存！
pub static TANTIVY_BUILD_RUNTIME: Lazy<Runtime> = Lazy::new(|| {
    let cfg = get_config();
    tokio::runtime::Builder::new_current_thread()
        .thread_name("tantivy_build")
        .thread_stack_size(THREAD_STACK_SIZE)
        .max_blocking_threads(
            cfg.compact.tantivy_builder_thread_num * cfg.limit.file_merge_thread_num,
        )
        .build()
        .unwrap()
});
```

此外，同文件 `src/infra/src/runtime/mod.rs:42-51` 定义了 `grpc_runtime`，`src/infra/src/runtime/mod.rs:79-109` 定义了可选的 `WAL_RUNTIME`（当主机 CPU 核数不少于 2 时可开启，将 WAL 磁盘写与 HTTP 请求解析彻底隔离开）。

| Runtime 名称 | 承载任务 | 隔离收益 |
| :--- | :--- | :--- |
| `main_runtime` | HTTP 网关（Axum）、SQL 解析与重写 | 保障 API 入口低延迟与健康探针及时响应 |
| `job_runtime` | 集群心跳、后台刷盘、Compactor、告警调度 | 后台重任务不阻塞对外服务 |
| `grpc_runtime` | 集群内部 gRPC 与 Arrow Flight 通信、OTLP gRPC | 避免内部 RPC 与外部 HTTP 互相争抢 |
| `datafusion_runtime` | DataFusion 物理执行计划（CPU 密集型计算） | 查询计算打满 CPU 时不影响网络收发 |
| `tantivy_build` | Tantivy 倒排索引构建（固定阻塞线程池） | 减少多核分配器堆碎片，降低 RSS 峰值 |
| `wal-runtime` | 可选专用 WAL 写入线程池 | 隔离磁盘 I/O 抖动对 HTTP 吞吐的冲击 |

---

## 1.5 进程启动与优雅停机编排（`src/main.rs`）

理解一个大型 Rust 服务端系统的最好方式，就是顺着 `main()` 看一遍它的**启动顺序**和**停机逆序**。OpenObserve 在 `src/main.rs` 中使用了经典的 **OS 线程 + 独立 Tokio Runtime + `oneshot::channel` 屏障同步** 模式。

先看全局内存分配器的条件编译（`src/main.rs:48-53`）：生产构建通过 `--features jemalloc` 或 `--features mimalloc` 替换系统默认的 glibc `malloc`，并在 `profiling` feature 下导出 `malloc_conf` 开启 jemalloc 堆采样，用于在线生成内存火焰图：

```rust
// 文件: src/main.rs:48-53
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
```

接着在 `main()` 中启动 `main_runtime` 并进入异步函数 `run()`（`src/main.rs:73-75`），整个生命周期严格按以下 6 步推进：

1. **CLI 与观测自举（`src/main.rs:85-165`）**：解析命令行参数（如自定义配置文件路径），初始化日志或 OpenTelemetry Tracer，打印系统 CPU/内存/磁盘缓存上限以及内存预算报告（`memory::memory_budget()`）。
2. **拉起 `job_runtime` 线程并等待就绪（`src/main.rs:167-329`）**：
   - 在独立的 OS 线程里构建 `job_runtime`，依次执行：集群注册保活 `cluster::register_and_keep_alive()` -> `config::init()` -> 数据库迁移 `migration::init_db()` -> `infra::init()` -> 加密主密钥启动 `cipher::boot()` -> `bootstrap::init()` -> `ingester::init()`（触发本地 WAL 异步回放） -> `job::init()`。
   - 初始化完成后通过 `job_init_tx.send(true)` 通知主线程放行；随后在 `job_shutdown_rx.await` 处挂起等待停机信号。
3. **拉起 `grpc_runtime` 线程并等待就绪（`src/main.rs:331-363`）**：在另一条独立 OS 线程启动 gRPC 与 Arrow Flight 服务，收到 `grpc_init_rx` 信号后再继续。
4. **节点上线与允许调度（`src/main.rs:374-405`）**：调用 `cluster::set_online()`，启动依赖 gRPC 的延迟任务 `job::init_deferred()`，最后调用 `cluster::set_schedulable()`（最多重试 10 次）把节点标记为可接收流量。
5. **运行 HTTP 主服务（`src/main.rs:450-453`）**：阻塞运行 `openobserve_api_http::server::run(web::ui_routes).await`，直到收到 `SIGTERM`/`SIGINT` 退出。
6. **逆序优雅停机（`src/main.rs:458-516`）**：
   - HTTP 停止接收新请求 -> 通知 gRPC 停止并 `join()` -> 通知 `job_runtime` 停止，执行 **`ingester::flush_all().await`** 把内存中的 WAL/MemTable 全部刷盘，再同步压缩偏移缓存 `db::compact::files::sync_cache_to_db().await`，最后调用 **`cluster::leave().await`** 优雅退出集群（必须在 `job_runtime` 销毁前完成，因为 NATS 连接任务运行在 `job_runtime` 上！）。

下面这段 `src/main.rs:291-316` 精准展示了 `job_runtime` 收到停机信号后的收尾顺序：

```rust
// 文件: src/main.rs:291-316
            job_init_tx.send(true).ok();      // 通知主线程：后台初始化全部完成
            job_shutdown_rx.await.ok();       // 阻塞等待主线程发来停机信号
            #[cfg(feature = "enterprise")]
            db::service_versions::wait_for_active_flushes().await;
            job_stopped_tx.send(()).ok();

            // 关键：把内存中尚未落盘的 WAL 缓存与 MemTable 刷写到磁盘，防止停机丢数据
            _ = ingester::flush_all().await;
            // 同步 Compactor 的压缩进度偏移量到元数据数据库
            _ = db::compact::files::sync_cache_to_db().await;

            // 注意：NATS 连接任务寄宿在当前 job_runtime 中，因此必须在 runtime 销毁前离开集群
            if let Err(e) = cluster::leave().await {
                log::error!("Failed to leave cluster: {e}");
            } else {
                log::info!("Node left cluster");
            }
```

这一套启动与停机编排体现了扎实的生产级系统功底：**启动时先底盘（集群/DB/Ingester）再内部总线（gRPC）最后对外流量（HTTP）；停机时严格逆序（先断 HTTP -> 再停 gRPC -> 最后刷盘 WAL 并离群），确保零数据丢失与零僵尸节点。**

---

下一章，我们将沿着数据写入路径一路向下，看看一条 JSON 或 OTLP 日志是如何穿过 Axum 网关、经过 Schema 推导、写入 Snappy 压缩的本地 WAL 和 Arrow MemTable，最终变成对象存储上的 Parquet 文件的。继续阅读 [第 2 章：写入链路、本地 WAL 与 Parquet 刷盘流水线](./02-ingestion-wal-and-parquet-pipeline.md)。


---

<a id="part-2"></a>

## 第 2 章：写入链路、本地 WAL 与 Parquet 刷盘流水线

## 2.1 写入路径要解决的三大核心矛盾

任何面向对象存储（S3/GCS）的可观测性引擎，在写入端都面临三个互相冲突的工程诉求：

1. **低延迟与高吞吐**：客户端（Fluent Bit、Vector、OpenTelemetry Collector、Prometheus）每秒可能发送数十万条日志或指标，期望写入接口在几毫秒内返回 `200 OK`。
2. **不丢数据（Durability）与实时可查（Freshness）**：如果在内存中攒够 128 MB 再写 S3，进程一旦崩溃就会丢失最近几分钟的数据；同时运维人员刚发完版，希望 1 秒内就能在控制台搜到最新日志，等不到 S3 刷盘完成。
3. **拒绝对象存储小文件灾难**：S3 的写入成本按请求次数计费，且几 KB 的 Parquet 文件既浪费列存压缩率，又会让后续查询的元数据和 I/O 放大百倍。

OpenObserve 的解法是一条经典的 **LSM 风格四级写入流水线**：

```
HTTP / gRPC 写入请求 (JSON / OTLP / Prom Remote Write / Loki / HEC)
    │
    ▼ 1. 协议解码 + VRL 流水线转换 + 动态 Schema 推导与校验
ProcessedBatch (WAL 序列化字节 + Arrow RecordBatch 内存列块)
    │
    ├───────────────────────────────┐
    ▼ 2a. 持久化保底                 ▼ 2b. 实时可见
本地 WAL 文件 (Snappy + CRC32)    内存 Arrow MemTable (分片 RwMap)
    │                               │ 达到大小/时间阈值触发 Rotate
    │                               ▼ 3. 冻结与本地落盘
    │                          Immutable -> 本地 .parquet / .pack 文件
    │                               │
    └──── 进程崩溃时异步回放恢复 ────┘
                                    ▼ 4. 后台批量推送 (job/files/parquet.rs)
                              对象存储 (S3/GCS) + 元数据目录 (file_list) 登记
```

这条链路把“**客户端确认延迟**”和“**对象存储落盘延迟**”彻底解耦：HTTP 请求只需把数据推进 `Writer` 的写入队列并落入本地 WAL + MemTable 即可返回；而把数据打包成 Parquet、构建初始索引、上传 S3 并在 `file_list` 登记，全部交由后台异步线程池完成。

---

## 2.2 多协议接入层与反压保护

OpenObserve 的写入接入层位于 `src/api/ingest/src/request/`（HTTP）和 `src/api/grpc/src/`（gRPC）。打开 `src/api/ingest/src/request/logs/ingest.rs`，可以看到它统一承接了多种工业标准协议：

- **通用 JSON / Bulk / Multi**：兼容 Elasticsearch `_bulk` 与原生 JSON 数组。
- **OTLP（OpenTelemetry Protocol）**：同时支持 HTTP Protobuf（`application/x-protobuf`）、HTTP JSON 与 gRPC，并在 `otlp_utf8.rs` 中专门处理非法 UTF-8 字节清洗。
- **生态兼容协议**：Splunk HEC（`hec_collector.rs`）、Grafana Loki Push（`loki.rs`）、AWS Kinesis Firehose、GCP Pub/Sub、Datadog（`datadog.rs`）。

在进入核心存储前，写入链路设置了三道**防雪崩熔断器（Circuit Breaker）**，一旦触发直接返回 `503 Service Unavailable`，让上游采集器退避重试，保护节点不发生 OOM 或磁盘打满：

1. **内存熔断器（`src/ingester/src/memory_breaker.rs`）**：监控进程 RSS 与内存预算。
2. **MemTable 配额检查（`src/ingester/src/writer.rs:70-79`）**：比对 `INGEST_MEMTABLE_ARROW_BYTES` 指标与 `memory_budget().quota(MemoryConsumer::MemTable)`。
3. **磁盘空间熔断器（`src/ingester/src/writer.rs:86-115`）**：读取每 60 秒更新一次的原子指标 `NODE_DISK_TOTAL` / `NODE_DISK_USAGE`（避免在热路径上频繁执行 `statvfs` 系统调用），支持按百分比（如阈值 90 表示已用超 90% 熔断）或绝对剩余 MB 数（阈值大于等于 100 时按 MB 判定）触发熔断。

```rust
// 文件: src/ingester/src/writer.rs:70-79
// 检查所有 MemTable 占用的 Arrow 内存总量是否超过预算配额
pub fn check_memtable_size() -> Result<()> {
    let cur_mem = metrics::INGEST_MEMTABLE_ARROW_BYTES
        .with_label_values::<&str>(&[])
        .get();
    if cur_mem >= memory_budget().quota(MemoryConsumer::MemTable) as i64 {
        Err(Error::MemoryTableOverflowError {})
    } else {
        Ok(())
    }
}
```

---

## 2.3 动态 Schema 推导与防护边界

日志和链路数据天然是半结构化的（Schema-less），用户随时可能在 JSON 里新增一个字段。OpenObserve 并不要求用户提前建表，而是在写入时通过 `src/schema/src/lib.rs` 自动推导并演进 Arrow Schema：

1. **字段类型推导**：调用 `infer_json_schema_from_map` 扫描每批 JSON 记录，映射为 Arrow 的 `Int64`、`Float64`、`Boolean`、`Utf8` 等基础类型，并自动补充内部系统列：`_timestamp`（微秒级时间戳）、`_o2_id`（基于雪花算法 `SnowflakeIdGenerator` 生成的唯一行 ID）、`_o2_ingest_ts`（服务端入库时间）等（见 `src/schema/src/lib.rs:25-29`）。
2. **时间窗口策略丢弃（Window Discard）**：为了防止客户端时钟错乱写入 1970 年或 2099 年的脏数据导致创建海量无效历史分区，OpenObserve 强制校验 `ZO_INGEST_ALLOWED_UPTO` 和 `ZO_INGEST_ALLOWED_IN_FUTURE`。超窗数据会被**策略性丢弃**而不影响同批次其他合法记录（`src/schema/src/lib.rs:70-91`）。
3. **宽表爆炸防护（Columns Limit）**：如果业务日志把动态 UUID 当成了 JSON Key，会导致 Parquet 出现几万列从而撑爆内存。`check_request_columns_limit` 会直接拦截超过 `ZO_COLS_PER_RECORD_LIMIT` 的记录（`src/schema/src/lib.rs:102-123`）：

```rust
// 文件: src/schema/src/lib.rs:102-123
pub fn check_request_columns_limit(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    num_fields: usize,
) -> Result<(), anyhow::Error> {
    if num_fields <= get_config().limit.req_cols_per_record_limit {
        return Ok(());
    }
    // 累加 Prometheus 写入错误指标，方便定位异常业务流
    metrics::INGEST_ERRORS
        .with_label_values(&[
            org_id,
            stream_type.as_str(),
            stream_name,
            SCHEMA_CONFORMANCE_FAILED,
        ])
        .inc();
    Err(get_request_columns_limit_error(
        &format!("{org_id}/{stream_type}/{stream_name}"),
        num_fields,
    ))
}
```

---

## 2.4 分片 Writer、预构建 Batch 与双写架构

进入 `src/ingester/` 后，OpenObserve 做了两个非常漂亮的性能优化：

### 优化一：把 CPU 密集型转换移出消费循环（`ProcessedBatch`）

在早期的写入引擎设计中，往往是把原始 JSON 扔进 `mpsc` 通道，让单个消费协程既做 JSON 转 Arrow 又做磁盘 WAL 写。这样一来，单条流就会卡在单个 CPU 核的序列化速度上。

OpenObserve 在 `src/ingester/src/lib.rs:77-88` 引入了 `ProcessedBatch`：HTTP 工作线程并发把 JSON 提前转换成 **WAL 序列化字节** 和 **Arrow `RecordBatch`**，消费循环只负责纯顺序 I/O 与内存追加：

```rust
// 文件: src/ingester/src/lib.rs:77-88
/// 预处理完成的写入批次：把 CPU 密集的 JSON -> Arrow 转换移出单一消费循环，
/// 让后台 Writer 专注于顺序 WAL 写入与 MemTable 追加。
pub struct ProcessedBatch {
    /// 原始条目元数据
    pub entries: Vec<Entry>,
    /// 已序列化的 WAL 字节块
    pub bytes_entries: Vec<Vec<u8>>,
    /// 已构建好的 Arrow RecordBatch，可直接供内存实时查询
    pub batch_entries: Vec<Arc<entry::RecordBatchEntry>>,
    /// 序列化后的 WAL 字节总大小（用于判断是否触发文件轮转）
    pub entries_wal_size: usize,
    /// Arrow 内存占用总大小（用于判断 MemTable 配额与轮转）
    pub entries_arrow_size: usize,
}
```

### 优化二：分桶 Writer 消除全局锁竞争

在 `src/ingester/src/writer.rs:49-67` 中，全局 `WRITERS` 被拆分成多个桶（`Vec<RwMap<WriterKey, Arc<Writer>>>`），通过 `get_table_idx` 按 `org_id` + `stream_name`（或 `thread_id` + `stream_name`）做 64 位哈希分片，并支持给超大流量流分配独立桶（`MEM_TABLE_INDIVIDUAL_STREAMS`）：

```rust
// 文件: src/ingester/src/writer.rs:59-67
pub struct Writer {
    idx: usize,
    key: WriterKey,
    wal: Arc<RwLock<WalWriter>>,      // 本地 WAL 顺序写句柄
    memtable: Arc<RwLock<MemTable>>,  // 内存活跃列存表（支持热查）
    next_seq: AtomicU64,              // 无锁单调递增序列号
    created_at: AtomicI64,            // 创建时间（用于 TTL 超时强制轮转）
    // mpsc 异步通道：串联 Produce（写入）、Rotate（冻结轮转）、Close（关闭）三种信号
    write_queue: Arc<mpsc::Sender<(WriterSignal, crate::ProcessedBatch, bool)>>,
}
```

---

## 2.5 本地 WAL 格式：Snappy 帧压缩 + CRC32 校验

打开 `src/wal/src/writer.rs:116-171`，可以看到 OpenObserve 的本地 WAL 文件设计得极其紧凑、自包含且零外部依赖：

- **文件头**：写入魔数 `FILE_TYPE_IDENTIFIER_WITH_HEADER` + 4 字节大端序 Header 长度 + 序列化 Header，并立即 `sync_all()` 确保文件头落盘。
- **记录帧格式**：每条写入块（Chunk）采用 **`[4 字节 CRC32 校验和][4 字节压缩后长度][Snappy Frame 压缩负载]`** 的布局。
- **缓冲区复用与防膨胀**：每次 `write()` 复用 `self.buffer`，并调用 `self.buffer.shrink_to(super::SOFT_MAX_BUFFER_LEN)`，防止偶发超大请求把缓冲区永久撑大。

```rust
// 文件: src/wal/src/writer.rs:116-171
    pub fn write(&mut self, data: &[u8]) -> Result<()> {
        self.buffer.clear();
        // 如果之前某个超大 batch 撑大了 buffer，这里自动缩回软上限，防止常驻内存泄漏
        self.buffer.shrink_to(super::SOFT_MAX_BUFFER_LEN);

        let uncompressed_len = data.len();
        u32::try_from(uncompressed_len).context(EntrySizeTooLargeSnafu {
            actual: uncompressed_len,
        })?;

        // 先占位 8 字节（4B checksum + 4B compressed_len），压缩完后再回填
        self.buffer
            .write_u64::<BigEndian>(0)
            .expect("cannot fail to write to buffer");

        // 一遍流式完成 Snappy 帧压缩 + CRC32 计算，避免二次内存遍历
        let mut encoder = snap::write::FrameEncoder::new(HasherWrapper::new(&mut self.buffer));
        encoder.write_all(data).context(UnableToCompressDataSnafu)?;
        let (checksum, buf) = encoder
            .into_inner()
            .expect("cannot fail to flush to a Vec")
            .finalize();

        let compressed_len = buf.len() - std::mem::size_of::<u64>();
        let compressed_len = u32::try_from(compressed_len).context(EntrySizeTooLargeSnafu {
            actual: compressed_len,
        })?;

        // 回到偏移 0 处回填 BigEndian 校验和与压缩长度
        let mut buf = std::io::Cursor::new(buf);
        buf.set_position(0);
        buf.write_u32::<BigEndian>(checksum).context(WriteChecksumSnafu)?;
        buf.write_u32::<BigEndian>(compressed_len).context(WriteLengthSnafu)?;

        let buf = buf.into_inner();
        let bytes_written = buf.len();
        self.f.write_all(buf).context(WriteDataSnafu)?;

        self.bytes_written += bytes_written;
        self.uncompressed_bytes_written += uncompressed_len;
        self.synced = false;
        Ok(())
    }
```

当节点意外崩溃重启时，`ingester::init()`（`src/ingester/src/lib.rs:124-142`）会在后台异步扫描 `wal` 目录，校验 CRC32 并回放所有尚未持久化为 Parquet 的 WAL 文件。注意代码里的一句关键注释：`Wal directory can have millions of files. Hence scanning must happen in async context to avoid blocking ingestion path.`——即使本地堆积了大量 WAL 文件，异步回放也不会卡死新流量的接入。

---

## 2.6 从 MemTable 到 Immutable 再到对象存储

MemTable 不会无限增长。在两种条件下会触发 **轮转（Rotate）**：

1. **容量触发**：单个 Writer 的 Arrow 字节数或 WAL 大小达到阈值。
2. **时间触发（TTL）**：`ingester::init()` 启动的后台定时任务每隔 `max_file_retention_time` 秒调用 `writer::check_ttl()`（`src/ingester/src/lib.rs:145-156`），强制轮转长时间未写满的冷流，保证数据尽快落盘上云。

轮转之后的生命周期分为清晰的 3 步：

1. **冻结为 `Immutable`（`src/ingester/src/immutable.rs:39-87`）**：旧的 MemTable 被移入全局 `IMMUTABLES` 映射表，新的写入立刻切到全新 MemTable。冻结期间，查询端调用 `read_from_immutable()` 依然可以无缝读到这些内存中的 `RecordBatch`，并通过 `memtable_ids` 去重，确保数据在“活跃 MemTable -> Immutable -> 磁盘 Parquet”状态切换瞬间既不漏读也不重读。
2. **本地落盘为 Parquet / Pack 文件（`src/ingester/src/lib.rs:170-193`）**：由 `mem_dump_thread_num` 个工作协程消费路径队列，调用 `immutable::persist_table()` 将内存中的 Arrow `RecordBatch` 编码写入本地 `.tmp` 文件，写完后通过原子 `fs::rename` 改名为 `.parquet`（`src/ingester/src/immutable.rs:115-120`），再删除对应的旧 WAL 文件。
3. **批量推送至对象存储并登记元数据（`src/jobs/src/job/files/parquet.rs:77-180`）**：
   - `file_move_thread_num` 个上传工作协程定时扫描本地 Parquet 文件。
   - **关键防孤儿检查（`src/jobs/src/job/files/parquet.rs:142-149`）**：每次上传前先调用 `infra::file_list::health_check().await` 检查元数据 DB 是否健康。如果 DB 宕机，宁可暂缓上传，也绝不把无法登记到 `file_list` 的“孤儿文件”扔进 S3。
   - 上传 S3 前，还会根据流配置按需合并同分区的本地小文件、生成初始 Tantivy/Bloom 索引，最后执行：`PUT 对象存储 -> 写入 file_list 元数据 -> 删除本地 Parquet 文件`。

```rust
// 文件: src/jobs/src/job/files/parquet.rs:142-158
        // 关键防呆：上传对象存储前先探测元数据 DB 健康状态，
        // 避免 DB 不可用时在 S3 留下大量无法被查询发现的“孤儿文件”
        if let Err(e) = infra::file_list::health_check().await {
            log::error!(
                "[INGESTER:JOB] DB health check failed, skip uploading to avoid orphaned files in object store: {e}"
            );
            continue;
        }

        if let Err(e) = scan_pending_delete_files().await {
            log::error!("[INGESTER:JOB] Error scan pending delete files: {e}");
        }
        if let Err(e) = scan_wal_files(tx.clone()).await {
            log::error!("[INGESTER:JOB] Error prepare parquet files: {e}");
        }
```

---

## 小结

通过把写入拆成 **“前置转换 -> 本地 Snappy WAL + Arrow MemTable -> 冻结 Immutable -> 本地原子落盘 Parquet -> DB 健康检查后批量上传 S3”** 这条流水线，OpenObserve 同时拿到了高写入吞吐、崩溃可恢复、秒级实时可查和对象存储友好四大特性。

数据已经静静地躺在 S3 的 Parquet 文件和 Ingester 的内存里了。下一章，我们来看当用户敲下一条 SQL 或 PromQL 时，OpenObserve 如何借助 **Apache DataFusion** 和 **Arrow Flight** 把它极速算出来。继续阅读 [第 3 章：DataFusion 查询引擎、SQL/PromQL 与分布式执行](./03-datafusion-query-engine-and-sql-promql.md)。


---

<a id="part-3"></a>

## 第 3 章：DataFusion 查询引擎、SQL/PromQL 与分布式执行

## 3.1 为什么选择嵌入 Apache DataFusion？

在自研分析型数据库时，最昂贵、最容易踩坑的部分从来不是“读一个 Parquet 文件”，而是**完整的查询引擎**：SQL 词法语法解析、逻辑计划优化（谓词下推、投影裁剪、常量折叠）、向量化物理算子（Hash Join、流式聚合、外部归并排序）以及内存溢出控制（Memory Pool）。

OpenObserve 没有重复造轮子，而是深度嵌入了 Rust 生态的事实标准查询引擎——**Apache DataFusion（v56.0.0）** 与 **Apache Arrow（v60.1.0）**。这样做带来了三大红利：

1. **零拷贝列式生态打通**：Ingester 的 MemTable、S3 上的 Parquet/Vortex 文件、DataFusion 的计算算子以及集群间传输的 **Arrow Flight**，全部使用同一种内存布局（Arrow `RecordBatch`），避免了传统系统在 JSON/Protobuf/行存对象之间反复序列化反序列化的巨大开销。
2. **高度可扩展的引擎钩子**：DataFusion 允许宿主程序注入自定义的 **AnalyzerRule / OptimizerRule / PhysicalOptimizerRule**、**ScalarUDF / AggregateUDF** 以及自定义 **`TableProvider` / `ExecutionPlan`**。OpenObserve 几乎把所有可观测性专属优化都挂在了这些钩子上。
3. **标准 SQL 与 PromQL 统一底座**：日志、链路、指标都能用标准 SQL 查；而针对 Prometheus 生态的 PromQL，OpenObserve 在 `src/promql/` 中实现了原生求值引擎，底层同样通过 `TableProvider` 复用这套列存扫描与分布式缓存。

---

## 3.2 一条 SQL 查询的完整生命周期

当用户在控制台输入一条日志查询，例如：

```sql
SELECT _timestamp, service_name, message
FROM default
WHERE match_all('timeout') AND status = 500
ORDER BY _timestamp DESC
LIMIT 100
```

在 OpenObserve 集群中，这条 SQL 会经历 **7 个清晰阶段**：

1. **SQL 解析与 AST 重写（`src/search/src/sql/`）**：
   - 使用 `sqlparser` 解析 SQL，通过一系列自定义 Visitor 提取出时间范围（`time_range`）、分区列过滤条件（`partition_column.rs`）、全文检索词（`match_all.rs`）和需要读取的列集合（`column.rs`）。
   - 通过 Rewriter 自动补全隐式字段（如 `_timestamp`、`_o2_id`）和排序项，保证分页与直方图统计一致。
2. **元数据目录初筛（`file_list` 时间与分区剪枝）**：
   - Leader 节点查询 `file_list` 元数据表，根据每份 Parquet 文件记录的 `min_ts` / `max_ts` 和分区键（如 `year/month/day/hour` 或自定义分区列），直接丢弃 99% 不在时间窗口内的历史文件。
3. **构建定制的 DataFusion `SessionContext`（`src/search/src/datafusion/context.rs`）**：
   - 注入 OpenObserve 专属的逻辑/物理优化规则、内存池（`memory_pool.rs`）以及全部自定义 UDF/UDAF。
4. **旁路索引二级剪枝（SBBF 布隆过滤器 + Tantivy 倒排索引）**：
   - 对剩余文件，先查 32 字节布隆过滤器（针对精确等值查询如 `trace_id = '...'` 或 `status = 500`）和 Tantivy 倒排索引（针对 `match_all('timeout')`），把真正包含目标行的文件和 **精确行号集合（`FileSelection`）** 筛出来（详见第 4 章）。
5. **物理计划切分与分布式 Scatter-Gather（Arrow Flight）**：
   - Leader（Router 或收到请求的 Querier）根据目标 `RoleGroup`（`Interactive` 或 `Background`）选出健康的 Querier 节点列表，按文件大小/时间分区把文件列表均匀分片，同时把**最近几秒的热数据查询**发往所有活跃的 Ingester。
   - 借助 `datafusion-proto` 将物理计划序列化，通过 **Arrow Flight（gRPC 流式列存协议）** 并行扇出到各个 Worker 节点。
6. **Worker 节点向量化执行（`DATAFUSION_RUNTIME`）**：
   - 每个 Querier 从本地内存/磁盘缓存或对象存储读取分配给自己的 Parquet/Vortex 文件（只读所需列 + 命中的 RowGroup/行号），在独立的 `DATAFUSION_RUNTIME` 线程池上跑 DataFusion 物理算子（过滤、局部聚合、局部 TopK）。
7. **Leader 汇聚与流式返回**：
   - Leader 收集所有 Worker（Querier + Ingester）通过 Arrow Flight 发回的中间 `RecordBatch` 流，执行最终归并聚合 / 全局排序 / `LIMIT` 截断，序列化为 JSON 或流式 SSE 响应返回前端。

---

## 3.3 定制 DataFusion `SessionContext` 与自定义 UDF

打开 `src/search/src/datafusion/context.rs:33-81`，可以非常直观地看到 OpenObserve 是如何组装一个专属的 DataFusion 执行上下文的：

```rust
// 文件: src/search/src/datafusion/context.rs:33-81
pub struct SearchContextBuilder {
    pub target_partitions: usize,
    pub contexts: Vec<PhysicalOptimizerContext>,
}

impl SearchContextBuilder {
    pub async fn build(self, req: &Request, sql: &Arc<Sql>) -> Result<SessionContext> {
        // 1. 生成三层自定义优化规则：逻辑分析 -> 逻辑优化 -> 物理计划优化
        let analyzer_rules = generate_analyzer_rules(sql);
        let optimizer_rules = generate_optimizer_rules(req, sql);
        let physical_optimizer_rules = generate_physical_optimizer_rules(req, sql, self.contexts);

        // 2. 构建 SessionContext，绑定 trace_id、工作组配额、文件排序属性（如按时间有序）
        let mut ctx = DataFusionContextBuilder::new()
            .trace_id(&req.trace_id)
            .work_group(req.work_group.clone())
            .analyzer_rules(analyzer_rules)
            .optimizer_rules(optimizer_rules)
            .physical_optimizer_rules(physical_optimizer_rules)
            .sort_order(FileSortOrder::from_sorted_by_time(sql.sorted_by_time))
            .build(self.target_partitions)
            .await?;

        // 3. 注册 OpenObserve 全套自定义标量/聚合函数，以及 JSON 路径函数扩展
        register_udf(&ctx, &sql.org_id)?;
        datafusion_functions_json::register_all(&mut ctx)?;

        Ok(ctx)
    }
}
```

在 `src/search/src/datafusion/udf/` 和 `udaf/` 下，OpenObserve 注册了大量面向可观测性场景的扩展函数：

| 类别 | 代表函数 | 源码路径 | 典型用途 |
| :--- | :--- | :--- | :--- |
| 全文检索 | `match_all`、`fuzzy_match_all`、`str_match` | `udf/fulltext/` | 跨所有全文索引字段检索关键词或模糊匹配 |
| 时间桶 | `histogram`、`time_range`、`date_format` | `udf/time/` | 日志直方图按固定时间窗口分桶聚合 |
| 数组/JSON | `arrjoin`、`arrcount`、`spath` | `udf/array/`, `udf/spath_udf.rs` | 提取嵌套 JSON 字段或处理标签数组 |
| 网络 IP | `ip_cidr_contains`、`is_private_ip`、`ip_subnet` | `udf/ip/` | 安全日志（SIEM）与网关访问日志的网段过滤 |
| 动态转换 | `transform_udf`、`cipher_udf` | `udf/transform_udf.rs` | 查询时动态执行 VRL 函数或字段解密 |
| 近似聚合 | `approx_topk`、`approx_topk_distinct`、`summary_percentile` | `udaf/` | 大规模日志高基数 Top-K 与分位数近似统计 |

这里有一个非常巧妙的源码细节：查看 `src/search/src/datafusion/udf/fulltext/match_all.rs:47-65`，你会发现 `MatchAllUdf::invoke_with_args` 居然直接返回错误！

```rust
// 文件: src/search/src/datafusion/udf/fulltext/match_all.rs:47-65
impl ScalarUDFImpl for MatchAllUdf {
    fn name(&self) -> &str {
        MATCH_ALL_UDF_NAME
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // 真正执行前，SQL 重写器已经把 match_all('kw') 展开成了针对所有全文列的
        // 组合过滤表达式（并尽量下推给 Tantivy 索引剪枝）；因此执行期不应走到这里！
        Err(DataFusionError::Internal(
            "match_all function don't support sql with multiple streams".to_string(),
        ))
    }
}
```

这就是典型的 **“占位 UDF + 计划重写”** 设计：先让 DataFusion 的 SQL 解析器合法通过 `match_all('timeout')` 的类型检查，随后在逻辑/物理计划阶段将其改写为具体的列级谓词与 Tantivy 倒排检索条件。

---

## 3.4 分布式 Scatter-Gather 与 Arrow Flight 编排

在多节点集群下，查询的真正总控在 `src/search_service/src/cluster/flight.rs`。它把分布式执行抽象为 **Leader（规划与归并）+ Worker（并行扫描与局部计算）** 两层，全程使用 Apache Arrow Flight 传输列式二进制帧：

```rust
// 文件: src/search_service/src/cluster/flight.rs:76-119（精简展示核心骨架）
pub async fn search(
    query_tracker: &QueryTracker,
    sql: Arc<Sql>,
    mut req: Request,
) -> Result<SearchResult> {
    let trace_id = query_tracker.trace_id();
    let mut took_watch = TookWatcher::new();
    let cfg = get_config();

    // 0. 空 Schema 快速返回，避免无意义的网络开销
    if sql.schemas.iter().any(|(_, schema)| schema.schema().fields().is_empty()) {
        return Ok((vec![], ScanStats::new(), 0, false, "".to_string()));
    }

    // 1. 查询元数据目录（file_list），基于时间范围与分区键获取候选文件列表
    let file_id_list = get_file_id_lists(
        trace_id,
        &sql.org_id,
        sql.stream_type,
        &sql.stream_names,
        sql.time_range,
    )
    .await?;
    // ...
    // 2. 在 Leader 上构建带有 RemoteScanContext 的 DataFusion 物理计划
    // 3. 将文件切片并按一致性哈希 / 负载均衡分配给目标 RoleGroup 的 Querier + 所有 Ingester
    // 4. 通过 Arrow Flight gRPC 并行拉取各节点的 RecordBatch 流，在 DATAFUSION_RUNTIME 完成最终归并
}
```

值得注意的是，Leader 还会把**聚合下推（Two-Phase Aggregation）**和**流式分页（`src/search_service/src/streaming/`）**融入物理计划：例如 `SELECT status, COUNT(*) GROUP BY status` 会在每个 Querier 上先算出局部 `Partial` 计数，网络上只传输几行聚合后的 `RecordBatch`，而不是把几千万行原始日志全拉回 Leader 再数。

---

## 3.5 原生 PromQL 引擎如何与列存协同？

很多只基于 SQL 的 OLAP 引擎在支持 Prometheus 指标时会尝试把 PromQL 翻译成 SQL（PromQL-to-SQL），但 PromQL 的很多语义——如 `rate()` 的计数器重置（Counter Reset）处理、5 分钟默认回看窗口（`lookback_delta`）、向量对齐（Vector Matching）与子查询网格（Subquery Grid）——翻译成 SQL 往往既冗长又低效。

OpenObserve 选择了更彻底的方案：在 `src/promql/` 中基于 `promql-parser` **用 Rust 原生实现了完整的 PromQL 求值引擎**，同时通过一个轻量的 `TableProvider` trait 与底层存储解耦。

查看 `src/promql/src/exec.rs:36-103`，可以看到整个 PromQL 上下文和执行入口非常干净：

```rust
// 文件: src/promql/src/exec.rs:36-52
#[derive(Clone)]
pub struct PromqlContext {
    pub query_ctx: Arc<QueryContext>,
    // 通过 trait object（Box<dyn TableProvider>）抽象底层数据源，
    // 生产环境对接分布式 Parquet/MemTable 扫描器，单测环境可无缝替换为内存 mock
    pub table_provider: Arc<Box<dyn TableProvider>>,
    pub label_selector: Vec<String>,
    /// 查询时间边界（微秒）；当 start == end 时为瞬时查询（Instant Query）
    pub start: i64,
    pub end: i64,
    /// 区间查询步长（Step）
    pub interval: i64,
    /// 默认回看窗口（5 分钟），用于解决采样点与查询网格不对齐的问题
    pub lookback_delta: i64,
    pub scan_stats: Arc<RwLock<ScanStats>>,
    pub warnings: Arc<RwLock<Vec<String>>>,
}
```

执行流程如下：
1. `promql_parser` 解析出 AST（`EvalStmt`），`MetricSelectorVisitor` 遍历语法树提取出所有涉及的指标名与标签匹配器（`=`、`!=`、`=~`、`!~`）。
2. `Engine::exec(&expr)` 自底向上求值：叶子节点调用 `table_provider` 从底层 Parquet + Ingester MemTable 拉取命中的时间序列样本（并借助 `src/metrics_index/` 的标签索引快速裁剪）；中间节点执行原生 Rust 实现的 `rate`、`increase`、`histogram_quantile`、二元向量运算（`binary/vector_operations.rs`）与聚合（`sum`/`avg`/`topk` 等）。
3. 最后根据 `is_instant = self.start == self.end` 格式化输出为 Prometheus 标准的 `vector` 或 `matrix` 响应，完美兼容 Grafana 的 Prometheus 数据源插件。

---

## 小结

通过 **“嵌入式 DataFusion（SQL）+ 原生 PromQL 引擎 + Arrow Flight 分布式 Scatter-Gather”** 的组合，OpenObserve 既获得了成熟 OLAP 引擎的向量化性能与标准 SQL 表达力，又完整保留了 Prometheus 生态的原生语义。

不过，如果每次查日志都要把 S3 上几百个 Parquet 文件全量下载解压再过滤，再快的 DataFusion 也会慢如蜗牛。下一章，我们深入 OpenObserve 性能跃升的秘密武器：**旁路索引（Tantivy Puffin + 32 字节转置布隆过滤器）与后台 Compactor**。继续阅读 [第 4 章：索引、布隆过滤器与后台 Compaction](./04-indexing-bloom-filters-and-compaction.md)。


---

<a id="part-4"></a>

## 第 4 章：索引、布隆过滤器与后台 Compaction

## 4.1 为什么纯 Parquet 还不够快？

Parquet 是非常优秀的分析型列式存储格式，但针对可观测性中最常见的两类“大海捞针”查询，纯 Parquet 存在天然短板：

1. **高基数精确点查**：例如 `WHERE trace_id = 'a9f3e2...'` 或 `WHERE user_id = 'u_88412'`。Parquet 的 RowGroup 统计信息只记录了 `min` 和 `max` 值；对于随机分布的 UUID/TraceID，几乎每个文件的 `[min, max]` 区间都会覆盖目标值，导致统计信息完全失效，只能暴力扫描所有文件。
2. **日志全文关键词检索**：例如 `WHERE match_all('connection reset by peer')`。Parquet 根本没有分词倒排表，暴力解压每个文件的 `message` 列并逐行正则匹配，在 TB 级日志上延迟会飙升到数十秒。

同时，Ingester 每隔几十秒刷盘上传的 Parquet 文件往往只有几 MB；如果一个高流量服务一天产生几万个小文件，光是元数据检索和 S3 `GET` 请求开销就会把查询拖垮。

OpenObserve 给出的系统级答案是 **“两类轻量级旁路索引 + 一个全能后台 Compactor”**：
- **Split-Block Bloom Filter（SBBF，`.bf` 文件）**：以极低存储开销（约原数据的 1%~2%）秒杀高基数等值点查。
- **Tantivy 全文倒排索引（封装为 Iceberg Puffin 文件）**：加速全文检索与 `ORDER BY _timestamp DESC LIMIT N` 提前终止。
- **后台 Compactor**：持续把零散小文件合并为大文件（支持 Parquet 与新一代列存 **Vortex**），构建/合并上述索引，并执行数据降采样与过期物理删除。

---

## 4.2 自研 32 字节转置 Split-Block Bloom Filter（SBBF）

在 `src/infra/src/bloom/sbbf.rs` 中，藏着 OpenObserve 源码里最具硬核算法美感的一段实现。

为什么 OpenObserve 没有直接用 Apache Parquet 官方 crate 自带的 `Sbbf`？源码头部注释（`src/infra/src/bloom/sbbf.rs:18-25`）一针见血地给出了原因：

> 官方 Parquet `Sbbf` 的公开接口要求把**整个文件的完整位图（几 MB）全量加载到内存**后才能做一次点查；而实际上，一次 Split-Block Bloom Filter 查询只需要 **32 字节（8 个 `u32`）**！

更绝的是，OpenObserve 在批量合并时采用了 **转置布局（Transposed `.bf` Layout）**：把一组文件的布隆过滤器按 Block 行转置存储。查询一个 `trace_id` 时，所有文件对应的 Block 索引完全一致，查询节点只需向对象存储发**一次 Range GET**，拉回这一行所有文件的 32 字节块，再用预先算好的 8 位掩码（`mask_from_hash`）在内存里瞬间扫完所有文件，把不包含该 `trace_id` 的 99.9% 的 Parquet 文件直接跳过！

来看 `src/infra/src/bloom/sbbf.rs:43-118` 的核心源码：

```rust
// 文件: src/infra/src/bloom/sbbf.rs:43-88
/// 一个 SBBF 块固定为 8 个 u32 = 32 字节（恰好半条 CPU 缓存行，极度缓存友好）
pub const BLOCK_BYTES: usize = 32;

/// Parquet 布隆过滤器规范中的 8 个魔数质数，用于为同一个值在块内算出 8 个比特位
pub const SALT: [u32; 8] = [
    0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
    0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];

/// 使用 fastmap 技巧把 64 位哈希的高 32 位映射到 [0, num_blocks) 区间，
/// 避免昂贵的整数取模指令，且不要求 num_blocks 必须是 2 的幂次
#[inline]
pub fn block_index(hash: u64, num_blocks: u32) -> u32 {
    let high = hash >> 32;
    ((high * num_blocks as u64) >> 32) as u32
}

/// 用哈希低 32 位算出 8 个单比特掩码；在转置布局下只需计算一次，
/// 即可复用到同组所有文件的 32 字节块检测中！
#[inline]
pub fn mask_from_hash(hash: u64) -> [u32; 8] {
    let key = hash as u32;
    let mut out = [0u32; 8];
    for i in 0..8 {
        let y = key.wrapping_mul(SALT[i]);
        out[i] = 1u32 << (y >> 27); // 取最高 5 位（0..31）作为当前 u32 的比特位偏移
    }
    out
}
```

单块零拷贝检测逻辑更是只有短短 10 行（`src/infra/src/bloom/sbbf.rs:109-118`）：

```rust
// 文件: src/infra/src/bloom/sbbf.rs:109-118
#[inline]
pub fn check_block_with_mask(block_bytes: &[u8; BLOCK_BYTES], mask: &[u32; 8]) -> bool {
    for (i, m) in mask.iter().enumerate() {
        let off = i * 4;
        // 直接从 32 字节切片按小端序解码 u32，零额外堆分配
        let word = u32::from_le_bytes(block_bytes[off..off + 4].try_into().unwrap());
        if word & m != *m {
            return false; // 只要有任意 1 bit 未命中，100% 确定该值不在此文件中
        }
    }
    true
}
```

---

## 4.3 Tantivy 全文倒排索引、Puffin 容器与 Top-N 提前剪枝

对于日志全文搜索，OpenObserve 集成了 Rust 生态最强的全文检索引擎 **Tantivy（v0.27，启用 `quickwit` 特性）**，相关封装集中在 `src/tantivy_utils/` 与 `src/search/src/tantivy/`。

### 为什么用 Puffin 封装 Tantivy？

原生 Tantivy 一个索引目录包含十几个零碎文件（`.term`、`.pos`、`.idx`、`.fast`、`.meta` 等）。直接把它们全扔进 S3 会让对象数量暴增 10 倍以上。

OpenObserve 在 `src/tantivy_utils/src/puffin/` 和 `puffin_directory/` 中实现了 Apache Iceberg 生态的 **Puffin 单文件容器格式**：
- 写入侧（`puffin_directory/writer.rs`）把 Tantivy 的所有索引文件打包成**单个旁路索引文件**上传对象存储，并在文件末尾写入统一的 Footer 元数据。
- 查询侧（`puffin_directory/reader.rs` + `footer_cache.rs`）通过 `CachingDirectory` 按需用 HTTP Range Request 只拉取需要的词典页和倒排表片段，配合本地 Footer 缓存，实现近乎零全量下载的远程索引检索。

### `SimpleSelectPruner`：给 `ORDER BY _timestamp DESC LIMIT N` 装上涡轮

日志检索界面 90% 的查询都是：“查找包含某关键词的最新 100 条日志（`ORDER BY _timestamp DESC LIMIT 100`）”。

如果时间范围是过去 7 天，传统引擎即便有倒排索引，也要把 7 天里所有文件的索引全查一遍。OpenObserve 在 `src/search/src/tantivy/pruner.rs:41-99` 实现了一个极为聪明的 **`SimpleSelectPruner`**：

1. 文件先按时间倒序分组（最新的文件组排在最前）。
2. 每查完一组文件的 Tantivy 索引，收集每个文件命中的前 `limit` 条精确 `(_timestamp, doc_id)` 候选对。
3. 查完当前组后，立即对照剩余未查文件组的全局最大时间戳边界（`group_suffix_bounds[group_id + 1]`）：只要当前已收集到的候选行中，时间戳严格大于剩余组最大时间的记录数已经达到 `limit`，**立刻终止后续所有历史文件组的索引查询**！
4. 最后将命中的精确 `doc_id` 集合转换成 `FileSelection` 传给 DataFusion，Parquet 读取器只解压包含这 100 行的极少数 RowGroup，真正做到“查 7 天如查 1 分钟”。

```rust
// 文件: src/search/src/tantivy/pruner.rs:74-99
    /// 判断 group_id 之后的所有历史文件组是否可以被安全剪枝丢弃：
    /// 只要已有至少 limit 条候选记录的时间戳严格优于后续所有文件组的时间边界，即可提前结束！
    pub fn should_prune_remaining_groups(&self, trace_id: &str, group_id: usize) -> bool {
        let Some(&bound) = self.group_suffix_bounds.get(group_id + 1) else {
            return false; // 已是最后一组，无可剪枝
        };
        // 每个文件的候选列表已按最佳顺序排好序，因此满足 beyond_bound 的元素构成连续前缀
        let beyond_bound =
            |&(ts, _): &(i64, u32)| if self.ascend { ts < bound } else { ts > bound };
        let guaranteed: usize = self
            .candidates
            .values()
            .map(|candidates| candidates.partition_point(beyond_bound)) // 二分查找计数
            .sum();
        if guaranteed < self.limit {
            return false;
        }
        log::info!(
            "[trace_id {trace_id}] search->tantivy: simple select limit {} satisfied by {guaranteed} matches before remaining groups, prune after group {group_id}",
            self.limit,
        );
        true
    }
```

---

## 4.4 后台 Compactor：小文件合并、降采样与 Vortex 列存

Compactor 的全部核心逻辑位于 `src/compaction/src/`，它采用 **一致性哈希（Consistent Hash）** 按流名称把合并任务均匀分摊到集群中的所有 `Role::Compactor` 节点，避免多节点抢占同一个流导致锁冲突。

### 合并策略（`src/compaction/src/merge/policy/`）

OpenObserve 针对不同场景设计了多种合并策略：

| 策略模块 | 适用场景 | 核心行为 |
| :--- | :--- | :--- |
| `size_bounded.rs` | 通用日志/链路/指标 | 按原始大小与压缩大小上限将小文件聚合成目标大小组（如 256 MB） |
| `metrics_open_hour.rs` | 指标当前活跃小时 | 增量合并已满组，保留尾部零碎文件等后续新数据到来，避免反复重写 |
| `metrics_closed_hour.rs` | 指标已封口历史小时 | 将整个小时的指标文件做最终整理与全局排序，最大化列存压缩比 |
| `downsampling.rs` | 长周期指标 | 按预设时间粒度对历史指标做预聚合降采样，大幅加速 30 天/90 天趋势图 |

打开 `src/compaction/src/merge/policy/size_bounded.rs:36-80`，可以看到一个非常讲究细节的“防写放大”规则：在开放小时（`limits.is_incremental == true`）下，凑不满目标大小的最后一组零碎文件会被故意留到下一轮再合并，避免同一个文件在 1 小时内被重复读写十几次：

```rust
// 文件: src/compaction/src/merge/policy/size_bounded.rs:53-79（核心截取）
        if exceeds_original_size
            || compressed_size + file.meta.compressed_size > max_file_size
            || (max_group_files > 0 && current_group.len() >= max_group_files)
        {
            if current_group.len() > 1 {
                groups.push(std::mem::take(&mut current_group)); // std::mem::take 零拷贝移出分组
            } else {
                current_group.clear();
            }
            original_size = 0;
            compressed_size = 0;
        }
        // ... 累加当前文件 ...

    // 关键细节：对于还在持续写入的“开放小时”（is_incremental == true），
    // 不强行合并末尾未达上限的余数文件，留给下一批新文件凑齐后再合，大幅降低写放大！
    if current_group.len() > 1 && !limits.is_incremental {
        groups.push(current_group);
    }
```

值得一提的是，OpenObserve `v0.93.0` 已经在 `src/search/src/datafusion/vortex.rs` 和 `src/tantivy_utils/src/index_builder/reader/vortex.rs` 中原生引入了新一代开源列存格式 **Vortex**（支持 BtrBlocks、Pco 数值压缩与延迟物化），作为 Parquet 的演进选项与 DataFusion 无缝衔接。

---

## 4.5 数据保留（Retention）与安全延迟删除

在对象存储架构下，**删除数据绝对不能“查到过期就立刻 `DELETE` S3 对象”**——因为此时可能正好有一个 Querier 正在读取这个文件，立刻物理删除会导致在线查询报错 `404 Not Found`。

OpenObserve 在 `src/compaction/src/retention.rs` 和 `src/jobs/src/job/mod.rs:139-170` 中实现了一套 **两阶段安全删除机制**：

1. **阶段一：逻辑摘除（`retention.rs`）**：
   - Compactor 定期遍历流列表（支持通过 `retention_allowed_hours` 限制只在业务低峰时段执行，避免与白天查询争抢 DB 资源）。
   - 先读本地内存缓存的流统计信息（`infra::cache::stats::get_stream_stats`），如果流里最老的数据都还没超过 `data_retention` 天数，直接跳过，**零数据库查询**（`src/compaction/src/retention.rs:116-120`）。
   - 对确认过期的文件，将其从活跃 `file_list` 表中移除，并写入待删除队列 `file_list_deleted`，同时联动标记对应的 `.bf` 布隆过滤器文件待删（`bloom_files_deleted`）。
2. **阶段二：宽限期后物理清理（`drain_deleted_files`）**：
   - 后台清理任务以 `cutoff = now_micros() - delete_files_delay_minutes * 60 * 1_000_000` 为界线，只真正调用对象存储 `DELETE` 接口删除那些“被逻辑摘除且已过宽限期”的文件。

```rust
// 文件: src/jobs/src/job/mod.rs:139-155
    async fn drain_deleted_files(&self, org_id: &str) -> Result<DrainPass, anyhow::Error> {
        let delay = config::get_config().compact.delete_files_delay_minutes;
        // 关键保护：保留一段延迟删除窗口，确保正在运行的查询不会因为文件突然消失而失败
        let cutoff = config::utils::time::now_micros() - delay * 60 * 1_000_000;
        let mut pass = DrainPass {
            capped: true,
            ..Default::default()
        };
        for _ in 0..DRAIN_MAX_BATCHES {
            let removed = usize::try_from(compaction::deleted::drain(org_id, cutoff).await?)?;
            if removed == 0 {
                pass.capped = false;
                break;
            }
            pass.removed += removed;
        }
        // ...
```

---

## 小结

OpenObserve 用 **32 字节转置 SBBF 布隆过滤器** 解决高基数点查，用 **Puffin 封装的 Tantivy 倒排索引 + `SimpleSelectPruner`** 解决全文检索与最新日志 Top-N 提前终止，用 **增量防写放大 Compactor + 两阶段延迟删除** 维护对象存储的健康度。

至此，单条流的“写、存、索、合、查、删”已经完整闭环。下一章，我们将视角拉高，看看 OpenObserve 如何把 **Metrics、Traces、Logs、实时/定时告警以及 VRL/JS 流水线** 全部统一到这一套底座之上。继续阅读 [第 5 章：Metrics、Traces、告警与 VRL 流水线的统一底座](./05-metrics-traces-and-alerts-pipelines.md)。


---

<a id="part-5"></a>

## 第 5 章：Metrics、Traces、告警与 VRL 流水线的统一底座

## 5.1 万物皆 Stream：统一数据模型 `StreamType`

第 1 章我们提到，传统可观测性方案需要维护 Logs、Metrics、Traces 三套独立集群。OpenObserve 之所以能把它们合而为一，核心抽象就落在 `src/config/src/meta/stream.rs:139-153` 定义的 `StreamType` 枚举上：

```rust
// 文件: src/config/src/meta/stream.rs:139-153
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize, ToSchema, Hash)]
#[serde(rename_all = "lowercase")]
pub enum StreamType {
    #[default]
    Logs,             // 日志流
    Metrics,          // 指标流（每个指标名对应一个独立 Stream）
    Traces,           // 分布式链路 Span 流
    Profiles,         // 持续性能剖析（Continuous Profiling）
    #[serde(rename = "service_graph")]
    ServiceGraph,     // 自动推导的服务拓扑依赖图
    #[serde(rename = "enrichment_tables")]
    EnrichmentTables, // 静态/动态维表（如 GeoIP、CMDB 资产映射），供 VRL 富化查询
    #[serde(rename = "file_list")]
    Filelist,         // 内部文件清单转储流
    Metadata,         // 元数据流
    Index,            // 索引流
}
```

在物理存储层，无论是 `Logs`、`Metrics`、`Traces` 还是 `Profiles`，在对象存储上都遵循同一套命名空间规范：`files/{org_id}/{stream_type}/{stream_name}/{partition_key}/{file_id}.parquet`（或 `.vortex`）。这意味着：
- **同一套 Ingester WAL / MemTable** 承接所有信号的高并发写入；
- **同一套 Compactor / Retention** 管理所有信号的压缩与生命周期；
- **同一套 DataFusion 引擎** 可以直接用标准 SQL 跨信号关联查询（例如把 `logs` 和 `traces` 按 `trace_id` Join，或用 SQL 统计 `metrics` 表的原始样本）。

当然，“统一底座”绝不等于“一刀切牺牲特化性能”。针对 Metrics、Traces、Pipelines 和 Alerts 各自的特点，OpenObserve 在接入层和执行层都做了极具针对性的专门优化。

---

## 5.2 Metrics：绕过 JSON 的列式快路径与标签索引

如果把 Prometheus Remote Write 发来的 Protobuf 指标先转成 `serde_json::Value`，再重新推导出 Arrow Schema，CPU 和内存分配开销会非常惊人。

为此，OpenObserve 在 `src/core/src/metrics/columnar.rs:42-89` 为指标写入设计了一条 **直接构造 Arrow 列的快路径（`ColumnarStream`）**：

- 每个 Prometheus 指标名（如 `http_requests_total`）被映射为一个独立的 `StreamType::Metrics` 流。
- 每个样本在列存中固定包含 3 个核心标识列：**`value`（`Float64`）**、**`_timestamp`（`Int64` 微秒）**、**`__hash__`（`UInt64`，由排序后的标签对哈希生成，用于唯一标识一条时间序列 Time Series）**，其余所有 Prometheus 标签（如 `pod`、`namespace`、`status`）均作为 `Utf8` 字符串列存储。
- 只要当前流的已有 Schema 符合该规范，`ColumnarStream::for_schema` 就会启用列式快路径，直接把 Protobuf 解码出的数值与标签写入 `ColumnarBuckets`，完全跳过 JSON 序列化与反序列化，并且使用 `hashbrown::HashMap`（基于 foldhash 而非 SipHash）加速高频标签列查找：

```rust
// 文件: src/core/src/metrics/columnar.rs:60-87
impl ColumnarStream {
    /// 只有当 Schema 中每个字段类型都与列式约定完全吻合时，才启用零 JSON 转换快路径；
    /// 否则自动回退到通用 JSON 推导路径，保证 100% 兼容性。
    pub(super) fn for_schema(schema: &Schema) -> Option<Self> {
        if schema.fields().is_empty() {
            return None;
        }
        let mut label_columns = Vec::with_capacity(schema.fields().len());
        let mut col_index = hashbrown::HashMap::with_capacity(schema.fields().len());
        let (mut value_col, mut timestamp_col, mut hash_col) = (None, None, None);
        for (idx, field) in schema.fields().iter().enumerate() {
            match (field.name().as_str(), field.data_type()) {
                (VALUE_LABEL, DataType::Float64) => value_col = Some(idx),
                (TIMESTAMP_COL_NAME, DataType::Int64) => timestamp_col = Some(idx),
                (HASH_LABEL, DataType::UInt64) => hash_col = Some(idx),
                (_, DataType::Utf8) => {} // 所有 Prometheus Label 均为 Utf8 列
                _ => return None,
            }
            label_columns.push(field.data_type() == &DataType::Utf8);
            col_index.insert(field.name().clone(), idx);
        }
        Some(Self {
            buckets: ColumnarBuckets::new(StreamType::Metrics, schema),
            present: vec![false; label_columns.len()],
            label_columns,
            value_col: value_col?,
            timestamp_col: timestamp_col?,
            hash_col: hash_col?,
            col_index,
            // ...
        })
    }
}
```

此外，在查询与压缩侧，OpenObserve 还提供了：
- **Native Histogram 支持**（`src/core/src/metrics/native_histogram.rs`）：完整兼容 Prometheus 原生指数分桶直方图。
- **专用指标标签索引**（`src/metrics_index/`）：针对 PromQL 中高频出现的 `label_values`、`/api/v1/series` 元数据接口和标签正则匹配提供极速响应。
- **自动降采样**（`src/compaction/src/merge/policy/downsampling.rs`）：把秒级高频指标在后台汇总成 1 分钟 / 10 分钟 / 1 小时降采样流，兼顾短期高精度与长期低延迟。

---

## 5.3 Traces：OTLP Span 拍平、服务拓扑与 GenAI 语义富化

在分布式链路追踪方面，OpenObserve 在 `src/core/src/traces/` 中直接接收标准 OTLP（gRPC/HTTP）Span，并将其自然映射为列存宽表：

1. **Span 字段拍平**：将 `trace_id`、`span_id`、`parent_span_id`、`operation_name`、`service_name`、`duration`（微秒耗时）、`start_time`、`end_time`、`span_status` 以及 `resource.attributes.*` / `span.attributes.*` 拍平为独立列，存入 `StreamType::Traces` 流。由于 `trace_id` 默认配置了 SBBF 布隆过滤器，根据 `trace_id` 查一条完整调用链（哪怕跨越 50 个微服务）只需毫秒级即可从海量文件中精准定位。
2. **自动服务依赖图（Service Graph）与 RED 指标**：后台任务 `service_graph` 和 `red_insights`（位于 `src/core/src/traces/service_graph/` 与 `red_insights.rs`）从链路父子 Span 关系中自动推导微服务调用拓扑以及请求率（Rate）、错误率（Errors）、耗时分布（Duration）。
3. **原生 GenAI / LLM 链路富化（`src/core/src/traces/otel/`）**：紧跟 OpenTelemetry GenAI 语义规范，`OtelIngestionProcessor` 在写入阶段就能自动识别 LLM 调用 Span（归类为 `Generation`、`Embedding`、`Agent`、`Tool` 等观察类型），自动提取模型名称、Input/Output Token 消耗，并结合组织级价格表计算每一次 AI 调用的实时费用（`pricing.rs`）。

---

## 5.4 Pipelines 与 Functions：VRL 沙箱 + QuickJS + 维表富化

真实生产环境的日志和链路往往需要“清洗、脱敏、拆字段、路由、过滤无用噪声、关联 GeoIP/资产信息”。OpenObserve 在 `src/transform/` 与 `src/api/pipelines/` 中内置了一套强大的 **流式数据处理管线（Pipelines）**，既能在**写入时（Real-time Pipeline）**实时执行，也能在**查询时（Query Function）**动态执行，甚至支持**定时调度（Scheduled Pipeline）**把聚合结果写入派生流（Derived Stream）。

它支持两种脚本引擎：
1. **VRL（Vector Remap Language，`vrl` v0.31）**：Datadog Vector 生态的高性能、内存安全、强类型 DSL，专为日志转换打造，编译后直接运行在 Rust 内部，几乎零序列化开销。
2. **嵌入式 QuickJS（`rquickjs` v0.11，`src/transform/src/js.rs`）**：满足习惯 JavaScript 语法的开发者需求。

特别值得称赞的是 OpenObserve 在 `src/transform/src/lib.rs:66-85` 对 **多租户 VRL 安全沙箱** 的严密防护。因为用户在 Web UI 上可以自由编写 VRL 脚本，如果不加限制，攻击者就能利用 VRL 内置函数发起 SSRF 攻击或窃取宿主机环境变量与文件！OpenObserve 在编译期直接将高危函数和文件参数全部拉黑封禁：

```rust
// 文件: src/transform/src/lib.rs:66-81
/// 任何情况下都强制禁止的 VRL 函数清单：彻底阻断 SSRF、DNS 探测、宿主机环境变量与文件读取
const DENIED_VRL_FUNCTIONS: &[&str] = &[
    "http_request",
    "dns_lookup",
    "reverse_dns",
    "get_env_var",
    "get_hostname",
    "parse_proto",
    "encode_proto",
    "validate_json_schema",
];

/// 禁止传递宿主机文件路径的 VRL 函数命名参数（如 parse_groks 的 alias_sources）
const DENIED_VRL_FILE_ARGUMENTS: &[(&str, &str)] =
    &[("parse_groks", "alias_sources"), ("parse_etld", "psl")];
```

同时，通过 `GLOBAL_ENRICHMENT_TABLES`（如 MaxMind GeoIP 数据库）和租户级 `ENRICHMENT_TABLES`（用户上传的 CSV/流式维表），VRL 脚本可以在微秒内完成 IP 归属地查询或错误码中文翻译。

---

## 5.5 统一告警引擎：实时告警 vs 定时告警

打开 `src/config/src/meta/alerts/alert.rs:47-66` 可以看到，OpenObserve 用同一套 `Alert` 数据模型统一了 Logs、Metrics、Traces 三种信号的告警，并通过 `is_real_time: bool` 优雅地区分了两条执行路径：

```rust
// 文件: src/config/src/meta/alerts/alert.rs:47-66（核心字段截取）
pub struct Alert {
    pub id: Option<Ksuid>,
    pub name: String,
    pub org_id: String,
    pub stream_type: StreamType,           // 统一支持 Logs / Metrics / Traces
    pub stream_name: String,
    pub is_real_time: bool,                // true = 写入热路径实时触发；false = 定时调度查询触发
    pub query_condition: QueryCondition,   // SQL 或 PromQL 查询条件
    pub trigger_condition: TriggerCondition, // 阈值、频次、静默期（Silence）与触发窗口
    pub destinations: Vec<String>,         // 通知目标（Slack/PagerDuty/Email/Webhook 等）
    // ...
}
```

两条路径的分工非常清晰：

| 告警类型 | 执行节点 | 触发机制 | 适用场景 |
| :--- | :--- | :--- | :--- |
| **实时告警（`is_real_time = true`）** | `Ingester`（写入热路径） | 数据进入 Ingester 时逐行匹配过滤条件，毫秒级触发通知 | 支付核心异常关键字、致命安全入侵事件（容忍零延迟） |
| **定时告警（`is_real_time = false`）** | `Scheduler`（原 `AlertManager`）+ `Querier (Background)` | 由分布式调度器按周期触发，向后台 Querier 发起 SQL 或 PromQL 聚合查询，比对阈值与静默状态机 | 5 分钟错误率超 1%、P99 延迟突破 500 ms、复杂复合告警（Composite Alerts） |

在通知与事件治理层（`src/core/src/alerts/`），OpenObserve 还内建了完整的告警生命周期管理：分布式租约防重复触发（`leases.rs`）、告警分组与静默窗口（`downtimes.rs`）、自动恢复通知（`recovery.rs`）、告警聚合升级为 Incident 事件（`incidents.rs`），以及覆盖 Slack、PagerDuty、Opsgenie、Teams、Discord、Email、Webhook、SNS 等十余种通知渠道的模板渲染器（`notifications/render/`）。

---

## 小结

通过 `StreamType` 这一核心抽象，加上 **Metrics 列式快路径**、**Traces OTLP 拍平与 GenAI 富化**、**VRL 沙箱流水线** 以及 **实时 + 定时双模告警**，OpenObserve 真正实现了“一份数据模型、一套存储引擎、一次运维投入，解决全部可观测性场景”。

不过，软件工程没有银弹。对象存储优先的存算分离架构带来了极致的成本优势，也必然伴随着独特的权衡与代价。下一章，我们将跳出具体代码，站在系统架构师的视角，冷静审视 OpenObserve 的设计取舍，并提炼出 6 条最值得带走的 Rust 工程经验。继续阅读 [第 6 章：架构权衡与 Rust 工程启示](./06-architecture-tradeoffs-and-lessons-learned.md)。


---

<a id="part-6"></a>

## 第 6 章：架构权衡与 Rust 工程启示

## 6.1 没有银弹：对象存储优先架构的四大核心权衡

读完前五章，你可能会觉得“无状态计算 + S3 + Parquet + DataFusion”简直是完美架构。但在真实的大规模生产环境中，任何架构选择都是在做**代价转移（Trade-off）**——OpenObserve 用极低的存储成本和极简的扩缩容弹性，换取了以下几个必须直面和治理的工程挑战：

### 权衡一：冷查询延迟（Cold Start Latency）

- **现实代价**：对象存储（S3/GCS）的单次 `GET` 首字节延迟通常在 20 ms ~ 100 ms，远高于本地 NVMe SSD 的 0.1 ms，更无法与纯内存引擎（如 Rudis）的微秒级延迟相比。如果一个查询需要拉取 50 个未命中缓存的 Parquet 文件及它们的 Puffin 索引 Footer，哪怕并发拉取，冷启动延迟也可能达到数秒。
- **OpenObserve 的应对**：
  1. 在 Querier 节点构建**内存 + 本地磁盘二级缓存**（`src/infra/src/cache/file_data/`），配合一致性哈希路由，让同一批文件尽量总是由同一台 Querier 节点处理，大幅提升缓存命中率。
  2. 通过 **32 字节转置 SBBF** 和 **Puffin Footer 缓存**，把每次索引探测压缩到极小的 Range GET。
  3. 针对 `ORDER BY _timestamp DESC LIMIT N` 使用 `SimpleSelectPruner` 提前终止，根本不去碰老文件。

### 权衡二：小文件风暴与后台 Compaction 成本

- **现实代价**：为了保证写入低延迟和防丢失，Ingester 必须按分钟级甚至秒级把 MemTable 刷盘上云；如果租户有成千上万个低流量小 Stream，每小时会产生海量几十 KB 的碎文件。Compactor 不断读取小文件、解压、重排序、建 Tantivy/Bloom 索引、再写回大文件，会消耗可观的 CPU、内存和对象存储 API 费用（写放大）。
- **OpenObserve 的应对**：
  1. 在 Ingester 侧引入 **Pack 文件机制**（`src/ingester/src/pack.rs`）与本地预合并，减少直接上传 S3 的碎文件数。
  2. 在 Compactor 的 `size_bounded` 策略中区分“开放小时（增量模式）”与“封口小时”，开放小时故意不合并末尾未凑满的余数文件，避免反复重写。
  3. 将 Compactor 独立为无状态可水平扩展的 `Role::Compactor` 角色，与在线查询节点彻底物理隔离。

### 权衡三：元数据目录（`file_list`）的扩展瓶颈

- **现实代价**：当对象存储里的文件数达到数千万甚至上亿级时，记录每个文件 `min_ts`、`max_ts`、大小、分区键的元数据目录（PostgreSQL / SQLite）本身就会成为单点压力源。如果每次写入和每次查询都要重度读写元数据 DB，DB 连接池会率先被打爆。
- **OpenObserve 的应对**：
  1. **上传前健康检查**：`parquet.rs` 上传 S3 前先探测 DB 健康状态，防止 DB 抖动导致 S3 与元数据不一致。
  2. **内存统计缓存与批量化**：流级别统计信息（`get_stream_stats`）常驻内存缓存，Retention 和空时间窗查询无需触达 DB；元数据写入采用批量聚合与本地文件清单转储（`file_list_dump`）。
  3. **多级时间分区**：按小时/天划分分区键，缩小单次元数据查询的索引扫描范围。

### 权衡四：热数据与冷数据的“双源融合”复杂度

- **现实代价**：为了让刚写入 1 秒的日志立刻可查，查询不能只读 S3，还必须同时向所有活跃 Ingester 扇出热数据查询，并在内存 MemTable、冻结 Immutable、本地落盘 Parquet 和 S3 Parquet 四种状态交界处保证**不漏不重（Exactly-once visibility）**。
- **OpenObserve 的应对**：通过单调递增的 `memtable_id`（`read_from_immutable` 中按 `memtable_ids` 集合去重）以及两阶段延迟删除机制，把状态切换窗口的竞态条件严密锁死。

---

## 6.2 架构选型对照：OpenObserve vs ClickHouse vs Rudis

把三种代表性架构放在一起对比，能帮你建立清晰的系统选型直觉：

| 对比维度 | OpenObserve（对象存储优先） | ClickHouse（本地列存优先） | Rudis（纯内存优先） |
| :--- | :--- | :--- | :--- |
| **核心假设** | 存储便宜无限，网络带宽充足，允许百毫秒级查询 | 本地 NVMe 极快，计算与存储紧耦合，追求极致分析吞吐 | 内存极快，数据集可装入 RAM，追求亚毫秒级点查 |
| **数据规模上限** | PB 级（几乎无单机磁盘容量上限） | TB~PB 级（受集群磁盘总量与分片数限制） | GB~TB 级（受集群内存总量限制） |
| **扩缩容速度** | 秒级（Querier/Ingester 无状态弹缩，无需数据搬迁） | 小时级（扩容后常需 Rebalance 历史数据分片） | 分钟级（主从同步或 Slot 迁移） |
| **最擅长场景** | 海量多信号可观测性（Logs/Metrics/Traces）、长周期低成本归档与交互分析 | 高并发实时 BI 报表、极速大宽表聚合分析 | 会话缓存、排行榜、分布式锁、高频低延迟 KV |
| **最不擅长场景** | 高频单行随机 `UPDATE`/`DELETE`、亚毫秒级事务点查 | 高并发小事务写入、低成本冷数据无限弹性 | 动辄数百 TB 的长周期日志归档 |

---

## 6.3 从 OpenObserve 源码提炼的 6 条 Rust 系统工程启示

即使你将来并不开发可观测性平台，OpenObserve 这套 42 个 crate、数十万行生产级 Rust 代码里沉淀的工程实践，也非常值得直接复用到你自己的 Rust 后端项目中：

1. **按工作负载物理隔离 Tokio Runtime，绝不“一池走天下”**
   - 参见 `src/infra/src/runtime/mod.rs`：把网络 I/O（HTTP/gRPC）、CPU 密集型计算（DataFusion）、重内存分配（Tantivy 构建）和磁盘写（WAL）拆到不同 Tokio Runtime。
   - 记住两个血泪细节：一是复杂递归 AST 场景把线程栈调大到 `16 MiB`；二是对高频临时分配的阻塞任务（如建索引）**限制固定阻塞线程数**，防止 jemalloc/mimalloc 为几十个临时线程各开一套 arena 造成内存碎片暴涨。

2. **把 CPU 密集型编解码移出串行消费循环**
   - 参见 `src/ingester/src/lib.rs` 的 `ProcessedBatch`：不要把原始 JSON 扔进 `mpsc` 让单个后台协程慢慢转 Arrow 再写磁盘；让多线程 HTTP Worker 并发完成 JSON -> Arrow/WAL 字节转换，后台消费循环只做纯顺序写和指针追加。

3. **热路径拒绝昂贵系统调用，用“定时刷新原子指标”替代**
   - 参见 `src/ingester/src/writer.rs:86-115` 的磁盘熔断器：与其在每次 HTTP 写入时调用 `statvfs` 检查磁盘剩余空间，不如后台每 60 秒更新一次 `Atomic` / Prometheus Gauge，热路径直接做一次无锁原子读。

4. **复用缓冲区但务必 `shrink_to` 防止“峰值记忆”**
   - 参见 `src/wal/src/writer.rs:118-122`：在长生命周期循环中复用 `Vec<u8>` 能大幅降低分配开销，但一旦遇到一次偶发的 100 MB 超大请求，`Vec::clear()` 不会释放容量！顺手加一行 `self.buffer.shrink_to(SOFT_MAX_BUFFER_LEN)` 就能彻底杜绝“长尾大请求导致的隐性内存暴涨”。

5. **站在巨人肩膀上，但在关键瓶颈处果断手写最小闭环**
   - OpenObserve 毫不犹豫地复用了 Apache Arrow、Parquet、DataFusion、Tantivy、VRL、Axum、Tonic 等顶级生态 crate；但当发现官方 Parquet 布隆过滤器必须全量加载几 MB 位图才能做一次点查时，果断在 `src/infra/src/bloom/sbbf.rs` 用 100 多行纯 Rust 手写了支持 32 字节 Range GET 的转置 SBBF——**既不重复造轮子，也不被轮子的默认假设绑架**。

6. **优雅停机必须按依赖关系严格逆序编排**
   - 参见 `src/main.rs:291-316` 与 `458-516`：用 `oneshot::channel` 精确控制“先断外部入口（HTTP） -> 再停内部总线（gRPC） -> 再刷盘本地 WAL 与元数据缓存 -> 最后在依赖它的 Runtime 销毁前完成集群离群（`cluster::leave()`）”。这种对生命周期顺序的洁癖，是区分玩具 demo 和工业级服务的关键分水岭。

---

全书核心章节到此完结。如果在阅读源码或章节时遇到不熟悉的 Rust 并发原语、Arrow/DataFusion 术语或可观测性专有名词，欢迎随时查阅 [附录：Rust 与可观测性/OLAP 大白话术语表](./glossary.md)。


---

<a id="part-7"></a>

## 附录：Rust 与可观测性 / OLAP 大白话术语表

本术语表用尽量通俗的中文，解释全书及 OpenObserve 源码中高频出现的 **Rust 语言/生态核心概念** 与 **可观测性/OLAP 存储计算术语**，方便随时查阅。

---

## 一、Rust 语言与并发核心术语

| 术语 | 源码常见写法 | 大白话解释 |
| :--- | :--- | :--- |
| **Cargo Workspace** | `Cargo.toml` 中 `[workspace] members` | 把一个大型项目拆成多个独立子库（crate）统一管理依赖和编译缓存。OpenObserve 拆成了 42 个 crate，修改一个模块不用重编整个项目。 |
| **`tokio` / `Runtime`** | `tokio::runtime::Builder` | Rust 最主流的异步运行时（相当于 Go 的 goroutine 调度器）。OpenObserve 启动了多个独立 Runtime 来隔离 HTTP、gRPC、DataFusion 和后台任务。 |
| **`Arc<T>`** | `Arc::new(...)`、`arc.clone()` | 原子引用计数智能指针（Atomically Reference Counted）。允许多个线程安全地共享同一份只读数据，`.clone()` 只增加计数，不拷贝底层数据。 |
| **`RwLock<T>` / `Mutex<T>`** | `Arc<RwLock<MemTable>>` | 线程同步锁。`Mutex` 一次只允许一个线程访问；`RwLock` 允许多个读线程同时读，但写线程独占。常与 `Arc` 组合实现跨线程共享可变状态。 |
| **`mpsc::channel`** | `tokio::sync::mpsc::channel` | 多生产者单消费者（Multi-Producer, Single-Consumer）异步消息队列。OpenObserve 用它把并发 HTTP 写入请求有序送入单个 Writer 消费循环。 |
| **`oneshot::channel`** | `tokio::sync::oneshot::channel` | 只能发一次消息的轻量级异步通道。非常适合像 `src/main.rs` 里那样做“子线程初始化完成通知”或“优雅停机信号”。 |
| **`LazyLock`** | `static DATAFUSION_RUNTIME: LazyLock<...>` | Rust 标准库提供的线程安全“首次访问时才初始化”的全局变量容器，替代了早期的 `lazy_static!` / `once_cell`。 |
| **`#[async_trait]`** | `#[async_trait::async_trait]` | 宏注解，用来在 trait（接口）里方便地定义 `async fn`（底层自动将返回值包装为 `Pin<Box<dyn Future>>`），方便做成动态分发的 `Box<dyn Trait>`。 |
| **`Box<dyn Trait>`** | `Arc<Box<dyn TableProvider>>` | Trait Object（动态分发对象，类似 Java/Go 的接口引用）。在运行时决定调用哪个具体实现，例如 `PromqlContext` 借此解耦真实存储与内存单测。 |
| **`AtomicU64` / `AtomicI64`** | `next_seq: AtomicU64` | CPU 硬件指令级支持的无锁原子整数，适合高并发计数、序列号生成和熔断器指标读取，无需加锁。 |
| **`#[global_allocator]`** | `tikv_jemallocator::Jemalloc` | 替换 Rust 默认内存分配器的属性宏。生产环境换用 `jemalloc` 或 `mimalloc` 可显著降低多线程高并发下的内存碎片与锁竞争。 |
| **`#[cfg(feature = "...")]`** | `#[cfg(feature = "enterprise")]` | 编译期条件编译开关。OpenObserve 用它把开源版、企业版、云版和内存剖析功能干净地隔离在同一份代码库里。 |
| **`std::mem::take`** | `std::mem::take(&mut current_group)` | 把可变引用里的值“偷”出来转移所有权，同时在原地留下该类型的默认值（如空 `Vec`），避免不必要的深拷贝。 |

---

## 二、Apache Arrow 与 DataFusion 生态术语

| 术语 | 源码常见位置 | 大白话解释 |
| :--- | :--- | :--- |
| **Apache Arrow** | `arrow` crate | 跨语言的**内存列式数据标准**。同一列的数据在内存中紧密连续排列，CPU 可以用 SIMD 向量化指令一次处理多个值，且跨组件传递零序列化开销。 |
| **`RecordBatch`** | `arrow::array::RecordBatch` | Arrow 中最基本的数据传输与计算单元，可以理解成“一小批按列存放的二维表格”（附带一份 `Schema` 和多列 `Array` 数组）。 |
| **Apache Parquet** | `parquet` crate | 磁盘/对象存储上的**列式文件格式**。把数据分成多个行组（RowGroup），每列单独压缩（Zstd/Snappy）并记录 `min/max` 统计值，极度节省存储空间且支持只读查询用到的列。 |
| **Vortex** | `vortex` / `vortex-datafusion` | 新一代开源列式存储格式（比 Parquet 更现代），主打 BtrBlocks/Pco 压缩与延迟物化（Late Materialization），OpenObserve 已将其纳入可选存储格式。 |
| **Apache DataFusion** | `src/search/src/datafusion/` | Rust 编写的嵌入式高性能查询引擎。提供 SQL 解析、逻辑优化、物理优化和向量化执行全套能力，是 OpenObserve SQL 查询的核心大脑。 |
| **`SessionContext`** | `SearchContextBuilder::build` | DataFusion 的查询会话上下文，用来注册表、自定义函数（UDF）、优化规则和内存池配额。 |
| **`TableProvider`** | `src/search/src/datafusion/datasource/` | DataFusion 的数据源接口。只要实现这个 trait，任何数据（S3 Parquet、内存 MemTable、远程节点）都能像一张普通 SQL 表一样被查询。 |
| **`ExecutionPlan`** | DataFusion 物理执行算子 | 查询计划最终落地的可执行算子（如扫描算子、过滤算子、哈希聚合算子），执行时会以异步流（`SendableRecordBatchStream`）的形式向上游吐出 `RecordBatch`。 |
| **UDF / UDAF** | `src/search/src/datafusion/udf/` | 用户自定义标量函数（Scalar UDF，如 `match_all`、`ip_cidr_contains`）与聚合函数（Aggregate UDF，如 `approx_topk`）。 |
| **Arrow Flight** | `src/search_service/src/cluster/flight.rs` | 构建在 gRPC 之上的高性能列式数据传输协议。OpenObserve 用它在集群 Leader 和 Querier/Ingester 之间高速流式传输 `RecordBatch`，免去 JSON/Protobuf 编解码。 |
| **`object_store`** | `object_store` crate | Rust 社区统一的对象存储抽象层，一套代码无缝对接 AWS S3、GCP GCS、Azure Blob、MinIO 与本地文件系统。 |

---

## 三、可观测性与 OLAP 存储引擎术语

| 术语 | 源码常见位置 | 大白话解释 |
| :--- | :--- | :--- |
| **WAL（Write-Ahead Log）** | `src/wal/` | 预写式日志。数据先顺序追加写进本地磁盘日志保底，再写入内存结构；即便进程突然崩溃，重启后也能通过回放 WAL 找回未上传 S3 的数据。 |
| **MemTable / Immutable** | `src/ingester/src/memtable.rs`, `immutable.rs` | 源自 LSM-Tree 的内存双阶段结构。活跃 `MemTable` 承接实时读写；写满或超时后瞬间冻结为只读 `Immutable`，由后台线程异步编码成 Parquet 落盘，不阻塞新写入。 |
| **Schema Evolution（模式演进）** | `src/schema/src/lib.rs` | 日志字段随时会新增，引擎在写入时自动推导新字段类型并平滑合并到流的 Schema 中，无需人工提前 `ALTER TABLE`。 |
| **File Pruning（文件剪枝）** | `file_list`、SBBF、Tantivy | 查询优化的头号武器：在真正下载解压数据文件之前，利用时间范围、分区键、布隆过滤器和倒排索引，提前排除掉 99% 以上不可能命中结果的文件。 |
| **SBBF（Split-Block Bloom Filter）** | `src/infra/src/bloom/sbbf.rs` | 分块布隆过滤器。把位图切成 32 字节的小块，单次等值查询只需检查 1 个 32 字节块里的 8 个比特位；只要有 1 位为 0，就 100% 确定该值不在文件中（可能有极低误判率，绝无漏判）。 |
| **Tantivy & Puffin** | `src/tantivy_utils/` | Tantivy 是 Rust 版 Lucene 全文倒排索引引擎；Puffin 是一种单文件容器格式，把 Tantivy 的十几个零碎索引文件打包成一个大文件存进 S3，并支持按需 Range 读取。 |
| **Compaction（后台合并压缩）** | `src/compaction/` | 后台持续把零散的小 Parquet 文件合并成大文件（如 256 MB），顺便完成重排序、构建索引和历史指标降采样，防止“小文件灾难”。 |
| **Scatter-Gather（扇出汇聚）** | `src/search_service/src/cluster/` | 分布式查询经典模式：Leader 把任务切分并并发派发（Scatter）给多台 Worker 节点并行计算，再把各节点算出的中间结果收集归并（Gather）返回给用户。 |
| **OTLP（OpenTelemetry Protocol）** | `opentelemetry-proto` | 云原生可观测性的统一传输协议，用同一套 Protobuf/JSON 规范传输 Logs、Metrics、Traces 三大信号。 |
| **PromQL** | `src/promql/` | Prometheus 的时间序列查询语言，擅长计算计数器速率（`rate`）、分位数（`histogram_quantile`）与多维标签向量运算。 |
| **VRL（Vector Remap Language）** | `src/transform/` | 专为日志和事件清洗设计的轻量级安全脚本语言，用于在入库或查询时做字段解析、脱敏、过滤与维表富化。 |
| **Circuit Breaker（熔断器）** | `src/ingester/src/memory_breaker.rs` | 自我保护机制。当节点内存或本地磁盘超过安全红线时，主动拒绝新写入并返回 `503`，防止节点 OOM 崩溃引发雪崩。 |

