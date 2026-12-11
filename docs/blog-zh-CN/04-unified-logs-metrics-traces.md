# 第 4 篇：Logs / Metrics / Traces 三合一 —— 如何在一套架构里统一 SQL、PromQL 与链路追踪

前面三篇，我们主要拿日志举例，把 OpenObserve 的存算分离、写入管线和 DataFusion 查询引擎讲透了。但很多工程师心里一定有个问号：**日志、指标、链路追踪长得完全不一样，传统大厂都要用三套完全不同的数据库来伺候它们，OpenObserve 凭什么能把它们强行塞进同一套 Parquet + DataFusion 底座里，而且还不四不像**？

这一篇，我们就来拆解“三合一统一可观测性”背后的建模智慧与工程取舍。

---

## 一、前置背景知识（零门槛）

先快速对齐三个概念，哪怕你从未用过 Prometheus 或 OpenTelemetry 也能立刻看懂：

### 1. PromQL 与时间序列（Time Series）

在指标监控的世界里，一条数据叫做一个**时间序列**，由三部分组成：指标名（如 `http_requests_total`）、一组标签键值对（如 `service="order", status="500"`），以及一连串的 `(时间戳, 浮点数值)` 采样点。**PromQL** 是 Prometheus 发明的专用查询语言，特别擅长写 `rate(http_requests_total[5m])` 这种计算“过去 5 分钟每秒增量速率”的时序公式——如果拿标准 SQL 来写同样逻辑，会非常啰嗦。

### 2. OpenTelemetry（OTLP）与 Span 树

OpenTelemetry 是如今可观测性领域的统一采集标准（协议叫 OTLP）。在链路追踪里，一次用户请求会生成一个全局唯一的 `trace_id`。请求每经过一个微服务或数据库调用，就会产生一条 **Span** 记录，里面带着自己的 `span_id`、上游调用者的 `parent_span_id`、开始时间、持续耗时和标签。把相同 `trace_id` 的所有 Span 按父子关系连起来，就是你在排障界面看到的瀑布流火焰图。

### 3. 基数爆炸（High Cardinality）

在传统指标库里，标签组合的数量叫做**基数**。如果你不小心把 `user_id`（有 1000 万个不同取值）当成了指标标签，Prometheus 的内存倒排索引会瞬间膨胀到几十 GB 甚至直接 OOM 崩掉，这就是监控领域闻风丧胆的“高基数灾难”。

---

## 二、现有方案的痛点与竞品对比

把三种信号拆成三套独立系统（例如 ELK + Prometheus/Mimir + Jaeger/Tempo），在真实生产环境中会制造三大顽疾：

1. **三倍基础设施与认知成本**：运维团队要同时精通 Lucene 调优、TSDB 块压缩与 Thanos/Mimir 分片、以及链路采样存储；开发团队要同时学三种查询语言。
2. **排障上下文割裂**：当指标大盘告警显示支付接口 P99 飙升时，你无法直接在同一个引擎里把“慢指标”关联到“具体慢 Trace”再下钻到“报错 Log”，往往只能手动记下时间窗和机器名，切换三个浏览器标签页逐个拼凑。
3. **高基数指标无处安放**：传统时序库对标签基数极度敏感，导致很多团队不得不刻意丢弃精细维度（比如不敢按租户 ID 或接口路径细分指标）。

| 能力维度 | 分治架构 (Loki + Mimir + Tempo) | 商业 SaaS (Datadog) | OpenObserve 统一架构 |
| :--- | :--- | :--- | :--- |
| 底层存储格式 | 文本块 + TSDB 块 + Parquet（三套） | 厂商闭源托管 | 统一 Parquet 列存 + S3 |
| 查询引擎 | 三套独立引擎（LogQL / PromQL / TraceQL） | 统一平台 | 统一 DataFusion + 原生 PromQL 引擎 |
| 跨信号关联 | 依赖前端跳转链接 | 体验极好但昂贵 | 原生共享底层流与元数据，支持统一关联 |
| 高基数指标承受力 | 较弱（TSDB 内存索引易爆） | 按自定义指标数天价收费 | 强（列存天生对高基数宽容） |

---

## 三、核心设计原理与架构权衡

OpenObserve 统一三支柱的核心洞察其实极其优雅：**剥掉表面协议的外壳，Logs、Metrics、Traces 在物理本质上全都是带时间戳的宽表事件流**。

```text
  Logs (JSON/OTLP)     Metrics (Prom Remote Write/OTLP)    Traces (OTLP Spans)
         |                           |                              |
         v                           v                              v
  [ Logs 写入管道 ]          [ Metrics 列式快路径 ]         [ Traces OTLP 解析与富化 ]
         |                           |                              |
         +---------------------------+------------------------------+
                                     |
                      全部映射为统一分区 Parquet 列存文件
                      /{org}/{logs | metrics | traces}/{stream}/YYYY/MM/DD/HH/
                                     |
         +---------------------------+------------------------------+
         v                           v                              v
  [ 标准 SQL 查询 ]          [ 原生 PromQL 引擎 ]          [ 链路瀑布图 & SQL 分析 ]
         |                           |                              |
         +---------------------------+------------------------------+
                                     v
                     共享同一套 DataFusion 向量化底座与 S3 缓存
```

### 1. 统一的数据模型映射

- **Logs**：最自然，每条日志就是一行，`_timestamp` 是时间列，其余 JSON 属性自动展开为独立列。
- **Metrics**：每个指标名对应一个独立的数据流（Stream），标签（如 `host`、`service`、`env`）映射为普通字符串列，指标值映射为浮点列 `value`，外加一个隐式的序列标识哈希列。由于 Parquet 对重复标签做了极致的字典编码和游程压缩，哪怕存在数百万个高基数组合，也不会像传统内存 TSDB 那样直接把内存撑爆。
- **Traces**：每个 Span 就是一行标准记录，核心列包括 `trace_id`、`span_id`、`parent_span_id`、`service_name`、`duration` 和各类 `attributes`。

### 2. 为什么既要有 SQL，又要内置原生 PromQL 引擎？

如果强迫运维工程师全用 SQL 写监控大盘，大家会立刻弃坑——因为全世界的 Grafana 监控模板、告警规则和 Kubernetes 监控生态都是用 **PromQL** 写的。

OpenObserve 的高明之处在于：**它没有简单把 PromQL 粗暴翻译成又臭又长的 SQL，而是在 Rust 里内置了原生 PromQL 解析与求值引擎，但把最底层的数据扫描、时间裁剪和标签过滤全部复用在了同一套 Parquet 存储与缓存之上**。

这样一来：
- 你现有的 Grafana 仪表盘可以直接把数据源指向 OpenObserve，一行 PromQL 规则都不用改；
- 同时，如果你需要对指标做复杂的跨表关联或即席统计，也可以直接切到 SQL 去查同一个指标流。

### 3. Traces 的秒级定位与分析双赢

传统链路系统（如 Tempo）通常只能按 `trace_id` 精确点查，想做“统计过去一小时所有耗时超过 500 毫秒且包含数据库报错的链路分布”非常吃力。而在 OpenObserve 里，因为 Span 本身就是结构化的 Parquet 列存表：
- 按 `trace_id` 查单条链路时，直接走 Bloom Filter 秒级命中该链路的所有 Span 并拼装瀑布树；
- 做全局性能分析时，直接跑 DataFusion 向量化 SQL 聚合，像查分析型数据库一样丝滑。

---

## 四、性能、成本收益与适用边界

三合一架构带来的最大红利，是 **极致的运维减负与数据打通**：同一套集群、同一套权限和保留策略、同一套 S3 桶、同一套告警与可视化界面，彻底消灭了数据孤岛。同时，对于指标监控场景，列式存储在面对高基数标签时比传统 TSDB 从容得多。

但统一架构也存在必须认清的权衡：

- **超低延迟高频指标查询仍弱于纯内存 TSDB**：如果你的核心诉求是每 5 秒刷一次几百个大屏面板、且要求每次 PromQL 查询在 10 毫秒内返回，把近期数据全部常驻内存的 Prometheus 或 VictoriaMetrics 依然比基于对象存储的引擎更敏捷。OpenObserve 通过后文会讲到的本地缓存和指标预聚合（降采样）来缩小这一差距，但物理介质的固有差异依然存在。
- **写入路径需要针对指标做专门优化**：指标的写入频率极高、单条记录极小，如果完全走重型 JSON 日志那套解析路径，CPU 会吃不消，因此 OpenObserve 在内部为 Metrics 单独开辟了更轻量的列式写入快路径。

---

## 五、下一步看源码

如果你想在源码里看到 Metrics 列式快路径、Traces OTLP 富化处理以及原生 PromQL 求值器如何共享底层基础设施，可以阅读源码导读：[第 5 章：Metrics、Traces 与告警流水线](../study-guide/05-metrics-traces-and-alerts-pipelines.md) 与 [第 3 章：DataFusion 查询引擎与 SQL/PromQL 执行](../study-guide/03-datafusion-query-engine-and-sql-promql.md)。
