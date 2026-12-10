# 第 5 章：Metrics、Traces、告警与 VRL 流水线的统一底座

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
