# 第 1 章：统一可观测性架构与多 Runtime 启动流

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
