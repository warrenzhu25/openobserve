# 附录：Rust 与可观测性 / OLAP 大白话术语表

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
