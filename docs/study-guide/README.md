> **零门槛先修**：如果直接读源码较吃力，建议先读 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md) · [原理博客单页版](../blog-zh-CN/openobserve-blog-full.md) · [原理博客 EPUB](../blog-zh-CN/openobserve-blog-zh-CN.epub)

> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](openobserve-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](openobserve-study-guide-zh-CN.epub)

# OpenObserve 深度解析：原理博客、核心源码导读与术语表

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
