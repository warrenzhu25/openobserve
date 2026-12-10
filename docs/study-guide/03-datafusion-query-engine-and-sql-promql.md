# 第 3 章：DataFusion 查询引擎、SQL/PromQL 与分布式执行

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
