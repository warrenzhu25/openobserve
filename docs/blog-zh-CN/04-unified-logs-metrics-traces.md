# 第 4 篇：Logs / Metrics / Traces / RUM 四维统一 —— 如何在一套底座里融合 SQL、原生 PromQL 与全栈关联

前三篇我们主要拿日志作为主角，把 OpenObserve 的存算分离、四级写入管线、DataFusion 查询引擎和四级剪枝漏斗彻底拆透了。但读到这里，许多有经验的架构师一定会抛出一个尖锐的质疑：

> **“日志、指标、链路追踪和前端 RUM 的数据形态天差地别——传统云原生社区（如 Grafana 栈）都把它们拆成了三套独立存储与查询引擎。OpenObserve 把四类信号全部塞进同一套 Parquet + DataFusion 底座，难道不会变成样样通、样样松的‘四不像’吗？”**

这是一个极其深刻的问题。历史上确实有不少“大一统数据库”因为强行用一套低效抽象去套所有场景而惨遭失败。OpenObserve 之所以没有沦为四不像，秘密在于它的核心哲学：**底层存储与基础设施彻底统一，接入热路径与查询语义层则做极度克制的专项特化**。

这一篇，我们就来逐一拆解 Logs、Metrics、Traces、RUM（及 Profiles）如何在同一个底座上共生共荣。

---

## 一、零门槛前置知识：理解时序、链路、高基数与 RUM

在看具体架构设计前，先用通俗语言对齐四个关键领域概念：

### 1. 时间序列（Time Series）与 PromQL 为什么难以翻译成 SQL？

在监控指标的世界里，一条**时间序列**由三部分唯一确定：
- **指标名**：如 `http_requests_total`；
- **一组标签键值对（Labels）**：如 `{service="order", env="prod", status="500"}`；
- **一连串 `(时间戳, 浮点数值)` 采样点**：例如每 15 秒上报一次当前累计请求数。

**PromQL** 是 Prometheus 发明的专用时序查询语言。很多只懂 SQL 的开发者常以为“把 PromQL 翻译成 SQL 不就行了？”——真动手写过的人都会崩溃，因为 PromQL 藏着三个让标准 SQL 极其别扭的原生语义：
1. **Counter Reset（计数器重置处理）**：`http_requests_total` 是一个单调递增的计数器，但服务重启时会瞬间归零（如 `1000 → 1050 → 12 → 60`）。PromQL 的 `rate(http_requests_total[5m])` 必须自动识别 `1050 → 12` 是一次进程重启，把实际增量正确算作 `(1050 - 1000) + 12 + (60 - 12)`，而不是算出一个荒谬的负数！
2. **默认 5 分钟回看窗口（`lookback_delta`）**：采集器每 15 秒抓一次点，可能和查询时间戳网格差了 3 秒。PromQL 在任意求值时间点 `t`，必须自动向前最多回看 5 分钟找到最新有效采样点，且若遇到 Prometheus 特殊的 `StaleNaN`（陈旧下线浮点标记值）则立刻判定序列已下线。
3. **多维向量对齐（Vector Matching）**：两个不同指标相除（例如 `errors / on(service, env) group_left requests`）涉及复杂的多对一标签集合匹配语义。

### 2. 基数爆炸（High Cardinality）

监控领域里，**基数（Cardinality）** 指的是“一个指标名下，所有不同标签值组合的总数”。
- 假设 `service` 有 20 个值、`status` 有 5 个值、`pod` 有 100 个值，总基数 = `20 × 5 × 100 = 10,000` 条时间序列，传统 TSDB 轻松应对。
- 如果某位研发不小心把 `user_id`（1,000 万个取值）或 `request_id` 塞进了指标标签，基数会瞬间飙升到**千万级**。传统内存型 TSDB（如 Prometheus、Mimir）必须在内存里为每一条活跃时间序列维护倒排索引项和压缩块句柄，千万级基数会瞬间吃掉上百 GB 内存导致集群雪崩 OOM！

### 3. OpenTelemetry（OTLP）与分布式 Span 树

**OTLP（OpenTelemetry Protocol）** 是云原生时代统一采集 Logs、Metrics、Traces 的工业标准协议。在分布式链路追踪里，一次外部请求会生成一个全局唯一的 `trace_id`。请求每穿越一个微服务接口、消息队列或数据库 SQL，就产生一条 **Span**，核心字段包括 `span_id`、`parent_span_id`、`service_name`、`operation_name`、`start_time`、`duration`（微秒耗时）与业务属性 `attributes`。把同一个 `trace_id` 的所有 Span 按 `parent_span_id` 组装成树，就是你在排障界面看到的调用瀑布图。

### 4. RUM（Real User Monitoring，真实用户监控）

后端指标和日志一切正常，但用户依然抱怨“页面打不开、点结算按钮没反应”——这就是前端盲区。**RUM** 通过在浏览器或移动端嵌入轻量级 SDK（软件开发工具包），直接采集真实用户侧的页面性能指标（Web Vitals：LCP 最大内容绘制、FID/INP 交互延迟、CLS 布局偏移）、JavaScript 报错堆栈、Fetch/XHR（浏览器异步请求）接口耗时、用户点击事件流、**Session Replay（DOM 网页结构录像回放）** 以及产品转化漏斗，并通过注入 W3C（万维网联盟）标准 `traceparent` HTTP 追踪头把前端一次点击直接串联到后端的 `trace_id`。

---

## 二、万物皆 Stream：统一数据模型 `StreamType`

OpenObserve 把所有可观测性信号合而为一的核心抽象极其干净：在内部元数据体系里，所有数据流都由一个统一的 **`StreamType`** 枚举来标识，核心成员包括：

| `StreamType` 枚举 | 物理含义 | 典型应用场景 |
| :--- | :--- | :--- |
| `Logs` | 半结构化日志与事件流 | 应用日志、网关访问日志、安全审计日志、RUM 事件与报错流 |
| `Metrics` | 指标时间序列流（每个指标名对应一个独立 Stream） | Prometheus / OTLP 监控大盘、容量规划与阈值告警 |
| `Traces` | 分布式链路 Span 流 | 微服务调用瀑布流、慢查询下钻、GenAI/LLM（大语言模型）调用追踪 |
| `Profiles` | 持续性能剖析流（扩展枚举类型） | 生产环境 CPU / 内存分配火焰图分析 |
| `ServiceGraph` | 自动推导的服务依赖拓扑流（企业版/扩展能力） | 微服务上下游调用拓扑图与 RED（请求率/错误率/耗时）黄金指标 |
| `EnrichmentTables` | 静态/动态维表流 | GeoIP（IP 地理库）、CMDB（运维资产配置库）、错误码中文说明，供 VRL 富化 |

（此外内部还定义了 `Filelist`、`Metadata`、`Index` 三类系统内部流类型，用于元数据转储与索引管理。）

无论属于哪种 `StreamType`，在物理层它们全部遵循同一套存储路径规范：
`files/{org_id}/{stream_type}/{stream_name}/{partition_key}/{file_id}.parquet`（或 `.vortex`）。

这一统一设计直接带来了四重结构性红利：
1. **一套写入底座**：全部信号复用同一套 Ingester 分片 WAL、Arrow MemTable 与三道熔断器；
2. **一套生命周期治理**：全部信号复用同一套 Compactor 合并引擎与两阶段 Retention（数据留存期）延迟删除；
3. **一套权限与控制面**：一套 RBAC（基于角色的访问控制）权限、一套组织多租户隔离、一套 S3 桶、一套告警与看板平台；
4. **原生跨信号关联**：因为 Logs、Metrics、Traces、RUM 全部躺在同一个 DataFusion 可见的 Parquet 湖里，工程师可以直接写一条标准 SQL 把前端 RUM 报错、后端 Logs 堆栈和 Traces Span 耗时按 `trace_id` 关联分析！

```text
  Logs(JSON/OTLP)  Metrics(PromRW/OTLP)  Traces(OTLP)  RUM(Browser)
        |                    |                 |             |
        v                    v                 v             v
  [通用JSON路径]    [ColumnarStream快路径] [Span拍平+AI] [RUM/Replay]
        |                    |                 |             |
        +--------------------+-----------------+-------------+
                             |
              统一写入 WAL + Arrow MemTable -> S3 Parquet/Vortex
              files/{org}/{stream_type}/{stream}/{YYYY/MM/DD/HH}/
                             |
        +--------------------+-----------------+-------------+
        v                    v                 v             v
  [DataFusion SQL]    [原生Rust PromQL]   [瀑布图+SQL]  [漏斗/Session]
        |                    |                 |             |
        +--------------------+-----------------+-------------+
                             v
           共享四级剪枝 (file_list / SBBF / Tantivy) + 多级缓存
```

接下来，我们看看 OpenObserve 在统一底座之上，针对 Metrics、Traces 和 RUM 分别做了哪些“绝不妥协”的专项深度优化。

---

## 三、Metrics 专项深度优化：列式快路径 + 原生 Rust PromQL 引擎

如果把 Prometheus Remote Write 每秒发来的几十万个指标样本，先反序列化成 `serde_json::Value`，再像日志一样走动态 JSON Schema 推导，CPU 和内存分配开销会瞬间爆炸。OpenObserve 在 Metrics 的写入、存储和查询三个环节都做了彻底特化。

### 1. 绕过 JSON 的 `ColumnarStream` 列式写入快路径

在 OpenObserve 中，每个 Prometheus 指标名（如 `http_requests_total`）被自动映射为一个独立的 `StreamType::Metrics` 数据流。它的列存 Schema 极其规整，固定包含 3 个核心强类型列加上若干标签列：
- **`value`**（`Float64`）：指标采样浮点值；
- **`_timestamp`**（`Int64`）：微秒级时间戳；
- **`__hash__`**（`UInt64`）：将当前序列所有排序后的标签键值对计算出的 64 位哈希值，作为该时间序列（Time Series）的唯一紧凑数字标识；
- **其余 Prometheus 标签**（如 `pod`、`namespace`、`status`、`method`）：全部映射为 `Utf8` 字符串列。

写入时，只要当前指标流的 Schema 符合上述规范，OpenObserve 就会立刻激活 **`ColumnarStream` 列式快路径**：
- 直接把 Protobuf 解码出来的数值和标签写入 `ColumnarBuckets`（Arrow 列式构建器），**全程零 JSON 对象创建、零序列化反序列化**；
- 内部采用基于高速非加密哈希（`foldhash`）的 `hashbrown::HashMap` 映射标签名到列索引，避开 Rust 标准库默认抗攻击哈希算法 SipHash 的计算开销；
- 一旦遇到某些特殊动态类型冲突，再平滑回退到通用 JSON 推导路径，做到性能与 100% 兼容性兼得。

### 2. 为什么列存对“高基数指标”宽容得多，但仍非毫无代价？

前面提到传统内存 TSDB 遇到千万级基数标签（如 `user_id`）会瞬间 OOM，而 OpenObserve 在**写入和存储侧**从容得多，原因在于**物理存储机制的根本差异**：
- 传统 TSDB 必须在内存里为每条活跃时间序列常驻倒排索引和压缩块句柄，百万乃至千万级序列会直接吃掉几十 GB 内存；
- OpenObserve 的 Metrics 本质上是按小时落盘在 S3 的 Parquet 列存文件，**不在内存里常驻全量历史序列倒排表**！标签列经 Parquet 编码压缩安稳躺在 S3 上，即使突发百万级高基数标签，Ingester 写入内存依然可控。

不过，高基数并非完全免费：在**查询侧**，如果一条 PromQL 一次命中了数十万条独立时间序列，Querier 依然必须在内存中物化每条序列的求值状态（受 `metrics_max_series_response` 等查询上限保护），且极高基数会降低 Parquet 字典编码的压缩比、增加扫描成本。因此生产实践仍应避免把无界 UUID 随意放进指标标签。

### 3. 原生 Rust PromQL 引擎 + `TableProvider` 解耦

为了兼容全世界的 Grafana 仪表盘和 Prometheus 告警规则，OpenObserve 没有走脆弱的“PromQL 翻译成 SQL”捷径，而是在 Rust 中基于 `promql-parser` **从零原生实现了完整的 PromQL 求值引擎**，同时通过一个极简的 `TableProvider` trait（Rust 接口抽象）与底层存储解耦：

1. **语法解析与选择器提取**：`promql_parser` 将 PromQL 解析为 AST（`EvalStmt`），`MetricSelectorVisitor` 扫描整棵语法树，提取出所有涉及的指标流名称和标签匹配器（`=`、`!=`、`=~`、`!~`）。
2. **列存与标签索引极速拉取**：`PromqlContext` 携带查询起止时间（`start`、`end`，当 `start == end` 时自动判定为瞬时查询 Instant Query）、步长（`interval`）以及默认 5 分钟回看窗口（`lookback_delta`），通过 `table_provider` 从底层 Parquet 文件和 Ingester MemTable 拉取命中的样本，并配合**专用指标标签索引（`src/metrics_index/`）**加速响应 Grafana 高频调用的 `/api/v1/series` 和 `/api/v1/label/<name>/values` 元数据接口。
3. **原生 Rust 时序算子求值**：自底向上原生执行 `rate`（精准处理 Counter Reset）、`increase`、`irate`、`histogram_quantile`（支持 Prometheus **Native Histogram** 指数分桶直方图）、向量二元对齐运算和 `sum` / `avg` / `topk` 聚合，最终输出高度兼容 Prometheus HTTP API 的 `vector`（瞬时向量）或 `matrix`（时间区间矩阵）格式。

为了直观感受这条路径有多高效，我们走一遍 Grafana 面板发出一条典型 PromQL `sum by (service) (rate(http_requests_total{env="prod"}[5m]))`（查过去 1 小时，步长 60 秒）的执行全过程：
1. **元数据与分区锁定**：引擎直接锁定 `StreamType::Metrics` 下的 `http_requests_total` 流，扩展起始时间 `start - 5m`（覆盖 `rate[5m]` 所需的左边界窗口），查 `file_list` 仅命中最近 2–3 个小时分区的少量 Parquet 文件；
2. **极速列裁剪扫描**：从 Parquet 中只读取 `_timestamp`、`value`、`__hash__`、`env`、`service` 这 5 列，其余十几个标签列（如 `pod`、`instance`、`region`）完全不从 S3 拉取；
3. **按 `__hash__` 紧凑分组计算速率**：因为每条时间序列在写入时就已经算好了 64 位整数 `__hash__`（64 位哈希碰撞概率在百万级序列下可忽略不计），求值器无需在查询期拼接几十字节的标签字符串做哈希表键，直接按 `u64` 哈希值高速分组，依次扫过每个 60 秒网格点完成 Counter Reset 检测与 `rate` 外推（extrapolation），最后按 `service` 累加输出标准的 Prometheus `matrix` 响应。

与此同时，Prometheus 生态近年来力推的 **Native Histogram（原生指数分桶直方图）** 也获得了原生支持：过去为了算接口 P99，每个微服务不得不预定义 15 个静态 `le`（less than or equal，分桶上界）桶（产生 15 条独立时间序列，基数瞬间乘 15）；而 Native Histogram 把所有指数桶紧凑编码在单条时间序列内，OpenObserve 在接入层与 PromQL 引擎中解析这些桶并直接计算高精度分位数，大幅压低序列基数。

### 4. 后台降采样（Downsampling，企业版/规则驱动）

如果用户拉取过去 90 天的 CPU 曲线，原始 15 秒采样点每条序列就有超过 50 万个点，全量扫描太慢。OpenObserve 的 Compactor 在后台提供了规则驱动的**指标降采样策略**：按预设聚合规则将封口后的秒级高频指标预聚合为 1 分钟、10 分钟或 1 小时粒度的粗粒度文件，兼顾短期高精度与长期趋势图的低延迟。

---

## 四、Traces 专项深度优化：点查分析双赢与原生 GenAI 语义富化

早期的开源链路追踪引擎（如早期 Grafana Tempo，近年已补充 TraceQL Metrics）长期主要针对“已知 `trace_id` 查单条链路”优化，一旦想做复杂的全局多维聚合（例如“统计过去 2 小时所有耗时超过 800 ms、调用了 `redis` 且属于 VIP 用户的接口分布”），往往力不从心。

OpenObserve 把 OTLP Span 直接拍平为结构化 Parquet 宽表后，一举拿下了“**毫秒级单链点查 + 任意 SQL 全局分析**”双赢：

1. **Span 拍平与 `trace_id` 极速定位**：
   接入层将每个 OTLP Span 的 `trace_id`、`span_id`、`reference_parent_span_id`、`service_name`、`operation_name`、`duration`（微秒）、`start_time`、`end_time`、`span_status` 以及嵌套的 `attributes` 拍平为独立强类型列。由于 `trace_id` 默认构建了 32 字节转置 SBBF 布隆过滤器，哪怕某条跨 50 个微服务的调用链散落在数千个历史文件里，每 256 个文件也只需 1 次 8 KB Range GET 即可批量筛除无关文件，快速捞出全部 Span 拼装瀑布流。
2. **自动 Service Graph 与 RED 黄金指标**：
   后台计算任务自动分析 Traces 流里的父子 Span 映射关系，自动推导出全公司的 **微服务调用依赖拓扑图**（`ServiceGraph` 流）以及每个服务的 **RED 指标（Rate 请求率、Errors 错误率、Duration 耗时分布）**——哪怕某些老旧业务服务根本没有埋点 Prometheus 指标，只要接了 OTLP Trace，照样自动长出完整的服务监控大盘！
3. **原生 GenAI / LLM 链路语义富化**：
   针对当下爆发的 AI Agent 与大模型应用可观测性需求，OpenObserve 在 Traces 写入管道中原生内建了符合 OpenTelemetry GenAI 语义规范的 **`OtelIngestionProcessor`**：
   - 自动识别 LLM 推理、向量检索和 Agent 工具调用 Span，归类为 `Generation`（文本生成）、`Embedding`（向量嵌入）、`Agent`、`Tool` 等观察类型；
   - 自动提取模型名称（如 GPT/Claude/Gemini 型号）、Prompt（输入提示词）/ Completion（输出补全）的 Input & Output Token 消耗量；
   - 结合组织级模型价格表，在入库阶段直接核算出每一次 AI 调用的实时美元成本，让团队可以直接用 SQL 统计“本周哪个 Agent 工作流烧掉了最多的 Token 费用”。

---

## 五、RUM 与 Profiles：补齐从浏览器到代码行的最后一公里

OpenObserve 并没有止步于后端三大支柱，而是沿着同一套 `StreamType` 底座向上下游各延伸了一步：

- **RUM（Real User Monitoring）全栈打通**：
  前端浏览器或移动 App 通过 RUM 接入端点上报页面性能事件（LCP、CLS、INP）、前端 JS 未捕获异常、资源加载瀑布和 DOM 变更录制流（Session Replay），这些数据在底层无缝存入 Logs 下的保留 RUM 流（如 `_rumdata`、`_rumlog`、`_sessionreplay`），并与后台产品分析模块（漏斗转化 Funnels、命名事件 Named Events）结合。最爽的排障体验在于：当你在 RUM 里看到某个用户在结账页点击报错时，可以直接回放他点击前 30 秒的屏幕操作录像，同时通过请求头里关联的 `trace_id` 一键穿透到后端 Traces 瀑布流和具体报错微服务日志！
- **Profiles（持续性能剖析）**：
  借助 `StreamType::Profiles`，后端服务持续上报的 CPU/Heap 剖析样本同样以列式结构归档在 S3 上，与同一时间窗的慢 Span、高 CPU 指标无缝对齐，打通“**用户页面卡顿（RUM）→ 网关延迟飙升（Metrics）→ 订单服务慢 Span（Traces）→ 报错上下文（Logs）→ 热点函数行（Profiles）**”的完整排障闭环。

---

## 六、跨信号关联实战与统一架构的诚实权衡

### 跨信号关联有多丝滑？

因为所有信号都共享同一个 DataFusion 查询引擎，你可以直接用标准 SQL 跨流关联（在 OpenObserve API 中，查询时间窗通常由请求参数 `start_time` / `end_time` 传入微秒时间戳；以下示例展示逻辑等价的关联查询，`_timestamp` 为微秒 `Int64` 整数）：

```sql
SELECT
    t.trace_id,
    t.service_name,
    t.operation_name,
    t.duration / 1000.0 AS duration_ms,
    l.message AS error_message
FROM "traces"."default" t
JOIN "logs"."payment_api" l
  ON t.trace_id = l.trace_id
WHERE t._timestamp >= 1747058400000000
  AND l._timestamp >= 1747058400000000
  AND t.duration > 1000000
  AND l.level = 'ERROR'
ORDER BY t.duration DESC
LIMIT 50
```

在传统“ELK + Mimir + Jaeger”三套独立集群架构里，要回答上面这个问题，工程师必须先在 Jaeger 里手工筛出慢 `trace_id`，再逐个复制粘贴到 Kibana 里翻日志；而在 OpenObserve 里，一条 SQL 一次出结果。

### 统一架构的坦诚权衡

当然，统一底座并不意味着在每一个单项指标上都能无视物理定律击败纯专用内存引擎：
- **极高频、亚 10 毫秒级指标大屏刷新**：如果你的核心监控大屏包含几百个面板、每 5 秒全体刷新一次，且苛求每一次 PromQL 在 10 ms 内返回，把近 2 小时数据全量常驻内存的 Prometheus 或开源时序库 VictoriaMetrics 依然比基于对象存储的引擎更敏捷。OpenObserve 借助下一篇将详细拆解的 **多级本地缓存**（内存 + NVMe 磁盘）和 **后台指标降采样**，已将热指标查询压低到几十毫秒级别，但冷数据回源 S3 时的首字节延迟依然客观存在。

至此，我们已经看清了 OpenObserve 如何把四种信号装进同一套底座。然而一个生产系统真正跑上几天后，真正的考验才刚刚开始：**S3 里不断涌出的小文件如何治理？热查询如何避免反复回源 S3？脏日志怎么实时脱敏？实时告警和定时告警怎么做到不重不漏？**

下一篇，我们揭晓 OpenObserve 生产稳定性的四大守护神：[第 5 篇：后台 Compactor、多级缓存、VRL 流水线与统一告警引擎](./05-compaction-caching-and-tradeoffs.md)。
