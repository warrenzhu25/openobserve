# 第 3 篇：用 DataFusion 查海量日志与指标 —— 四级剪枝、32 字节转置布隆过滤器与 Arrow Flight 分布式扇出

存得再便宜、写得再快，如果线上半夜突发 P0（最高级别）严重故障，你在搜索框里敲下一个 `trace_id` 或一条报错关键字，屏幕转圈两分钟都刷不出结果，那这套系统就是一堆废铁。

前两篇我们看到，OpenObserve 抛弃了 Elasticsearch 默认全字段倒排索引，把数据以列式 Parquet/Vortex 文件扔进了 S3。于是所有工程师最核心的疑问浮出水面：**没有常驻内存的全量倒排索引，面对 S3 上动辄几十 TB、几万个冷文件，OpenObserve 凭什么能在几百毫秒到几秒内，精准把你要的那 100 条日志捞出来，或者把过去 24 小时的 P99 延迟算出来？**

答案归结为一句话：**先用四级剪枝漏斗把 99.9% 的无关数据挡在门外，再把剩下的极少数目标列喂给 Apache DataFusion 向量化引擎，通过 Arrow Flight 在多台无状态 Querier 间并行算完。** 这一篇，我们把这整套查询黑魔法一寸一寸拆开。

---

## 一、零门槛前置知识：理解现代 OLAP 查询引擎的四块拼图

在追踪真实 SQL 执行链路之前，先用大白话建立四个底层核心直觉：

### 1. Apache Arrow 与 SIMD 向量化执行

传统数据库（如早期 MySQL）采用“**火山模型（Volcano Model）逐行执行**”：每处理一行，都要调用一次 `next()` 虚函数、解包字段、判断 `WHERE` 条件、再传给下一算子。扫描 1,000 万行就要执行 1,000 万次函数调用和分支跳转，CPU 流水线频繁失速。

**Apache Arrow** 是一套跨语言的**内存列式数据标准**，最基本的数据单元叫做 **`RecordBatch`**（例如每次装 8,192 行数据，按列连续存放在对齐的内存数组里）。

**向量化执行（Vectorized Execution）** 则是直接拿整列数组喂给现代 CPU 的 **SIMD（单指令多数据，如 x86 的 AVX2 / AVX-512 与 ARM 的 NEON 指令集）**：一条 CPU 指令同时比较 8 个甚至 16 个 32 位整数（对于 64 位整数如 `_timestamp` 则是 AVX2 一次 4 个、AVX-512 一次 8 个）！因为数据紧密连续，CPU 片上 L1/L2 高速缓存命中率极高，吞吐量比逐行处理显著高出一个数量级。更重要的是，在 OpenObserve 里，**Ingester MemTable、Parquet 解码结果与 DataFusion 计算算子全部采用同一种 Arrow 内存列式布局**，集群间则通过 **Arrow IPC**（进程间零拷贝列式二进制传输格式）帧直接流式传输，省去了传统系统里昂贵的行列转换与 JSON/Protobuf 编解码开销。

### 2. Apache DataFusion：嵌入式 Rust 查询引擎大脑

自己从零写一套工业级 SQL 引擎（词法语法解析、类型推导、谓词下推、公共子表达式消除、哈希聚合、外部溢写排序、内存配额管理）需要几十人年投入。OpenObserve 深度嵌入了 Rust 生态的事实标准查询引擎 **Apache DataFusion**，它像一套精密的乐高引擎，暴露了完整的扩展钩子（自定义分析/优化规则、自定义标量/聚合函数 **UDF / UDAF**、自定义数据源 `TableProvider`），让 OpenObserve 可以把全部可观测性专属黑科技直接焊进引擎内核。

### 3. Bloom Filter（布隆过滤器）的数学直觉

面对高基数随机字符串（如 `trace_id = 'a9f3e2b1...'` 或 `user_id = 'u_88412'`），Parquet 页脚自带的 `Min / Max` 统计会完全失效——因为每个文件的随机 UUID 范围几乎都是 `0000...` 到 `ffff...`，查询值落在所有文件的 `[min, max]` 区间内。

**布隆过滤器**用极小的二进制位图（Bitset）回答一个二元问题：“**这个值一定不在这个文件里，还是可能在这个文件里？**”
- 它通过哈希函数把每个出现过的值映射到若干个比特位并置为 `1`；
- 查询时，只要对应比特位里**有任意一位是 `0`**，就可以 **100% 确定该值绝对不在此文件中**（**零漏判 / Zero False Negatives**），直接把整个 Parquet 文件跳过；
- 如果所有对应比特位都是 `1`，说明大概率存在（存在极低且可控的误判率，OpenObserve 默认 **`ZO_BLOOM_FILTER_FPP = 0.01`**，FPP 即 False Positive Probability 误判率，默认 1%），再去真正打开文件精确核对即可。

假设 1,000 个文件里只有 1 个包含你的 `trace_id`，在 1% 误判率下，布隆过滤器能瞬间帮你排除掉 **989 个无关文件**，I/O 直接砍掉 **98.9%**！

### 4. Scatter-Gather（分布式扇出汇聚）与两阶段聚合

如果需要扫描 400 个 Parquet 文件并计算 `SELECT service, COUNT(*) GROUP BY service`：
- **愚蠢的做法**：10 台 Querier 把 4,000 万行原始日志全传回 Leader 节点，再由 Leader 汇总计数（网络被打爆、Leader 瞬间 OOM）。
- **聪明的做法（两阶段聚合 Two-Phase Aggregation）**：Leader 把 400 个文件拆成 10 份扇出（Scatter）给 10 台 Querier；每台 Querier 在本地只扫 40 个文件并算出局部计数（`Partial` 聚合，结果只有 20 行！），通过 **Arrow Flight** 把这 20 行列式结果发回 Leader，Leader 只需把 10 × 20 = 200 行合并求和（`Final` 聚合 Gather）即可返回。网络传输量从几 GB 锐减到几 KB！

---

## 二、一条 SQL 查询的 7 阶段端到端生命周期

让我们跟踪一条最典型的生产排障 SQL，看看它在 OpenObserve 集群里如何走完从敲下回车到结果呈现的 7 个阶段：

```sql
SELECT _timestamp, service_name, status, message
FROM payment_logs
WHERE _timestamp >= 1747058400000000 AND _timestamp < 1747062000000000
  AND trace_id = 'a9f3e2b1c4d5'
  AND match_all('connection reset')
ORDER BY _timestamp DESC
LIMIT 100
```

```text
  [SQL 请求经 Router 转发 -> 某台 Querier 充当 Leader]
                   |
  阶段 1: SQL 解析与 AST 重写
          (提取时间窗、分区列、match_all 词元与所需列)
                   |
  阶段 2: [漏斗 1] file_list 元数据目录剪枝
          (按 org/stream/时间窗/分区键 -> 淘汰绝大多数无关文件)
                   |
  阶段 3: 构建定制 DataFusion SessionContext
          (注入三层规则、受控内存池与专属 UDF/UDAF)
                   |
  阶段 4: 旁路索引剪枝
          +-- [漏斗 2] 32B 转置 SBBF (高基数 ID 过滤 -> 淘汰 ~99%)
          +-- [漏斗 3] Tantivy Puffin + SimpleSelectPruner (doc_id)
                   |
  阶段 5: 分布式 Scatter-Gather (Arrow Flight 序列化物理计划扇出)
          +-- 按 RoleGroup (Interactive/Bg) 分给健康 Querier 池
          +-- 同步扇出所有活跃 Ingester (读 MemTable/Immutable)
                   |
  阶段 6: [漏斗 4] Worker 在 DATAFUSION_RUNTIME 向量化执行
          (投影裁剪只读 4 列 + RowGroup 统计裁剪 + 局部过滤/TopK)
                   |
  阶段 7: Leader 流式汇聚 RecordBatch -> 全局排序/归并/LIMIT 100
```

> **图注（首次出现术语速览）**：`SessionContext`（DataFusion 单次查询的执行会话上下文）；`doc_id`（索引中精确对应到 Parquet 行号的文档编号）；`TopK`（仅保留排序最前 K 条记录的剪枝算子）。

下面我们重点深挖这套链路中最硬核的四个内核机制。

---

## 三、定制 DataFusion `SessionContext` 与“占位重写”UDF

OpenObserve 并不是把 SQL 原封不动扔给默认 DataFusion，而是通过 `SearchContextBuilder` 为每次查询组装一套高度定制的 `SessionContext`：

1. **三层优化规则钩子**：注入自定义的 `AnalyzerRule`（逻辑分析）、`OptimizerRule`（逻辑优化）和 `PhysicalOptimizerRule`（物理计划优化），同时传入文件排序元信息（如文件内部已按 `_timestamp` 有序，DataFusion 即可自动省去昂贵的全局重排序算子）。
2. **精细内存池隔离（`ZO_MEMORY_CACHE_DATAFUSION_MEMORY_POOL`）**：默认为空（解析为 `greedy` 贪心池），也可设为 `fair`（`FairSpillPool`，在单个内存池内部将配额公平分摊给所有支持溢写磁盘的算子，防止单个大排序把同池其他算子饿死）；配合单查询配额限制，从引擎层避免单条恶意全表排序打爆 Querier RSS。
3. **丰富的可观测性专属 UDF / UDAF**：
   - 全文检索：`match_all`、`fuzzy_match_all`、`str_match`；
   - 时间直方图：`histogram`、`time_range`、`date_format`；
   - 嵌套 JSON 与数组：`spath`、`arrjoin`、`arrcount` 以及全套 `datafusion-functions-json`；
   - 安全分析（SIEM，安全信息与事件管理）IP 函数：`ip_cidr_contains`（校验 IP 是否属于指定 CIDR 网段）、`is_private_ip`、`ip_subnet`；
   - 查询期动态转换：`transform_udf`（在查询时动态执行 VRL）、`cipher_udf`（敏感字段动态解密，企业版特性）；
   - 高基数近似聚合：`approx_topk`、`approx_topk_distinct`、`summary_percentile`。

其中有一个极具启发性的源码级设计叫 **“占位 UDF + 计划重写”**：当用户写 `WHERE match_all('connection reset')` 时，DataFusion 逻辑计划器之所以能顺利通过类型检查，是因为 `MatchAllUdf` 注册了一个返回 `Boolean` 的标量函数；但如果你在执行期真的调用它的 `invoke_with_args()`，它会直接报错！因为早在物理执行之前，OpenObserve 的自定义重写器（AST / 逻辑优化层）就已经把 `match_all('connection reset')` 拦截并展开成了针对该流所有全文索引列的组合谓词，同时下推给 Tantivy 倒排索引剪枝器——**既平滑通过了标准 SQL 类型校验，又无缝嫁接了非标准的全文倒排加速路径**（对于尚未建好索引的热文件或未开索引的字段，则会优雅回退到列级文本扫描）。

---

## 四、算法深度拆解：自研 32 字节转置 Split-Block Bloom Filter（SBBF）

这是 OpenObserve 内核里最具算法美感、最值得每一个系统工程师拍案叫绝的优化之一。

### 1. 为什么放弃 Apache Parquet 官方 crate 自带的布隆过滤器？

Apache Parquet 规范本身就定义了 Split-Block Bloom Filter（SBBF），官方 `parquet` Rust crate 也提供了现成实现。但 OpenObserve 团队在实测对象存储查询时发现了一个致命瓶颈：

> **官方 Parquet `Sbbf` 的接口要求先把整个 Parquet 文件的完整布隆过滤器位图（往往高达 1 MB 至 4 MB）全量下载并加载到内存后，才能做一次点查！**

假设一个小时分区里有 200 个 Parquet 文件，如果每个文件都要拉 2 MB 的布隆位图，光是查布隆过滤器就要从 S3 下载 **400 MB** 数据！这完全违背了“轻量级剪枝”的初衷。

而从数学原理上看，**一次 Split-Block Bloom Filter 的精确点查，根本不需要读取整个位图——它永远只需要读取其中短短的 32 字节（8 个 `u32` = 256 个比特位）！**

### 2. 32 字节半缓存行结构与零取模 `fastmap`

OpenObserve 干脆用 100 多行纯 Rust 手写了一套支持局部 Range GET 的 SBBF 引擎，核心逻辑优雅至极：

1. **每个 Block 固定 32 字节（8 个 `u32`）**：恰好是现代 x86/ARM CPU 64 字节缓存行（Cache Line）的一半，单次访存极度缓存友好。
2. **用 `fastmap` 替代昂贵的除法取模**：给定目标值（如 `trace_id`）的 64 位哈希 `hash`，用高 32 位通过乘法位移直接算出它落在第几个 Block：
   ```text
   high = hash >> 32
   block_idx = (high * num_blocks) >> 32
   ```
   既避开了耗时几十个 CPU 周期的整数取模指令，又不要求 `num_blocks` 必须是 2 的幂次。
3. **用 8 个奇数常量 `SALT` 算出 8 位掩码**：取 `hash`（Parquet 规范定义的极速 64 位非加密哈希 `xxh64`）的低 32 位，分别与 Parquet 规范定义的 8 个 32 位奇数常量做**溢出回绕乘法（`wrapping_mul`，模 2³²）**，各取最高 5 位（`0..31`）作为该 `u32` 里的比特位偏移，得到一个 `[u32; 8]` 掩码（256 位块中每个 `u32` 各置 1 位，共 8 位）。
4. **10 行零拷贝核对**：从目标 32 字节块按小端序逐个取出 8 个 `u32`，只要有任意一个 `(word & mask[i]) != mask[i]`，立刻返回 `false`——**100% 确定该文件不包含此 `trace_id`！**

### 3. 点睛之笔：转置 `.bf` 布局 —— 1 次 S3 Range GET 筛掉 256 个文件！

如果把 256 个 Parquet 文件的布隆过滤器各自存成 256 个独立小文件，查询时哪怕每次只读 32 字节，也要发 **256 次 S3 HTTP Range GET**（每次 20 ms 起步）。

OpenObserve 在 Compactor 构建布隆过滤器时（受参数 `ZO_BLOOM_FILTER_MAX_FILES_PER_BF` 控制，默认 **256**），施展了一个极其漂亮的**矩阵转置（Transposed `.bf` Layout）**：

```text
  传统逐文件布局 (需要 256 次 S3 Range GET):
  File_0.bf:   [Block 0 (32B)] [Block 1 (32B)] ... [Block K (32B)]
  File_1.bf:   [Block 0 (32B)] [Block 1 (32B)] ... [Block K (32B)]
  ...
  File_255.bf: [Block 0 (32B)] [Block 1 (32B)] ... [Block K (32B)]

  OpenObserve 转置布局 (1 次 8 KB Range GET 搞定 256 个文件!):
  batch.bf:
  Row 0: [F0:Blk0][F1:Blk0]...[F255:Blk0]   <-- 256 × 32B = 8 KB
  Row 1: [F0:Blk1][F1:Blk1]...[F255:Blk1]   <-- 256 × 32B = 8 KB
  ...
  Row K: [F0:BlkK][F1:BlkK]...[F255:BlkK]  <-- 仅拉 Row K 这 8 KB!
```

算一笔震撼人心的账（以同组 256 个文件、每文件传统全量布隆位图 2 MB 计）：
- 同组 256 个文件的 SBBF 在打包时统一按组内上限对齐 `num_blocks`，因此对于同一个 `trace_id`，它们对应的 `block_idx = K` **完全相同**；
- 查询节点只需向 S3 发起**唯一一次 8 KB（256 × 32 字节）的 HTTP Range GET**，拉回转置矩阵的第 `K` 行；
- 提前算好一次 `mask_from_hash(hash)`（仅需算一次！），在内存 L1 缓存里用微秒级时间连续扫完这 256 个 32 字节块，瞬间淘汰绝大多数无关文件（在 1% 误判率下，期望仅残留约 2–3 个误判文件，再由 Parquet 精确核对）！

对比传统全量加载（256 次请求、拉取 256 × 2 MB = 512 MB），转置 SBBF 将请求数从 **256 次降至 1 次**，传输字节从 **512 MB 压到 8 KB（约 64,000 倍缩减）**，这就是算法与对象存储物理特性共振的威力。

---

## 五、Tantivy + Puffin 单文件容器与 `SimpleSelectPruner` 提前终止

布隆过滤器专治**高基数精确等值点查**（如 `trace_id = '...'`、`request_id = '...'`、`user_id = '...'`；注意对 `status = 500` 这类低基数字段几乎每个文件都会出现，布隆过滤器帮不上忙），但它无法回答**全文分词检索**（例如 `match_all('connection reset')`）。为此，OpenObserve 为用户明确标记为“全文检索”的列，按需构建了基于 Rust 最强全文引擎 **Tantivy**（启用了云原生搜索引擎 Quickwit 的对象存储优化特性）的旁路倒排索引。

### 1. 为什么用 Iceberg Puffin 打包 Tantivy？

原生 Tantivy 的一个索引段（Segment）包含约 7–8 个零碎文件（`.term` 词典、`.idx` 倒排表与词频、`.pos` 词位置、`.fast` 正排快字段、`.fieldnorm`、`.store`、`.del` 以及 `meta.json` 等）。如果直接把每个 Parquet 对应的这批 Tantivy 文件全扔进 S3，对象数量会暴增约 8 倍，写入 PUT 费和删除开销都会显著放大。

OpenObserve 引入了 **Apache Iceberg**（主流开源云原生数据湖表格式）生态的 **Puffin 单文件容器格式**（文件扩展名通常为 `.ttv` / `.puffin`）：
- **写入/合并侧**：把一个数据文件对应的全部 Tantivy 内部碎片打包进**单个容器文件**，在文件末尾写入统一的目录偏移 Footer，一次 S3 PUT 搞定。
- **查询侧**：通过 `CachingDirectory` 和本地 Footer 缓存，查询时先读末尾 Footer，再按需用 HTTP Range GET **只拉取目标关键词对应的那几 KB 词典页和倒排表片段**，免去全量下载整个倒排索引文件的开销。

### 2. `SimpleSelectPruner`：给 `ORDER BY _timestamp DESC LIMIT N` 装上涡轮

仔细观察运维工程师每天在日志控制台敲的查询，绝大多数都属于同一类模板：“在过去 7 天里，找出包含 `timeout` 的最新 100 条日志（`ORDER BY _timestamp DESC LIMIT 100`）”。

如果采用朴素执行方式，哪怕有了倒排索引，引擎也要把过去 7 天里的 2,000 个索引文件全部查一遍，汇总完所有命中行再取前 100 条——查 7 天比查 1 小时慢几十倍。

OpenObserve 在 Tantivy 剪枝阶段设计了极为聪明的 **`SimpleSelectPruner` 提前终止算法**（严格前提：纯 `ORDER BY _timestamp` + `LIMIT` 无聚合查询，且全部 `WHERE` 过滤条件均可由该索引独立判定；若存在无法走索引的附加过滤条件，或搜索的是极其罕见的词元，则不会盲目提前终止）：

```text
  待查文件按时间倒序分组 (最新在前, 每组记录全局时间上界):
  Group 0 (今天 14:00~15:00)  --> 查索引命中 62 条 (ts 均 > 14:00)
  Group 1 (今天 13:00~14:00)  --> 查索引命中 58 条 (ts 均 > 13:00)
  --------------------------------------------------------------
  检查后续所有未查历史组的最大时间戳上界:
  group_suffix_bounds[2] = 今天 13:00:00
  当前已收集候选中, ts > 13:00:00 的记录数 = 62 + 58 = 120 >= LIMIT 100!
  ==> 数学上 100% 保证后续 7 天的 1,980 个文件绝不可能进入 Top 100!
  ==> 立即剪枝终止! 跳过剩余全部历史索引与数据文件!
```

更进一步，因为 Tantivy 建索引时严格按 Parquet 文件的行顺序分配 `doc_id`（`doc_id` 与 Parquet 行号一一对应），Tantivy 返回的不仅仅是“哪些文件命中了”，而是**精确到文件内部的 `(RowGroup, doc_id)` 行号集合（`FileSelection`）**！DataFusion 拿到这份精确行号清单后，Parquet/Vortex 读取器直接跳过所有未命中的 RowGroup，只解压并物化包含这 100 条日志的极少数数据页——在常见关键词场景下做到“**查 7 天如查 1 分钟**”。

---

## 六、分布式 Scatter-Gather 与 Arrow Flight 高效汇聚

当单次查询经过四级剪枝后，依然剩下数百个 Parquet 文件（例如过去 7 天全量错误率趋势统计），单台 Querier 串行处理会太慢。此时，OpenObserve 集群启动 **Leader + Worker 分布式 Scatter-Gather 执行模式**：

1. **Leader 节点（由 Router 将请求代理至某台 Querier 充当 Leader）**：
   - 从 `file_list` 获取候选文件清单，结合目标查询的 `SearchEventType` 自动路由到对应的 `RoleGroup`（人工查日志/大盘走 `Interactive` 组，定时告警/异步导出走 `Background` 组），选出当前健康的 Querier 节点列表；
   - 按 `ZO_FEATURE_QUERY_PARTITION_STRATEGY`（默认 **`file_hash`**，即按文件 ID 一致性哈希分发，也可选 `file_num` 或 `file_size`）将文件列表均匀切分给各 Querier——一致性哈希确保同一批热点文件大概率总被路由到同一台 Querier，大幅抬高该节点的本地磁盘与内存缓存命中率；
   - 将 DataFusion 物理执行计划通过 `datafusion-proto` 序列化，连同文件分片清单通过 **Arrow Flight（构建在多路复用 HTTP/2 gRPC 之上的高性能列式流协议）** 并行扇出到各个 Querier；
   - 同时，若时间窗口覆盖最近几分钟，Leader 并发向**所有活跃的 Ingester** 扇出查询，实时拉取仍留在 MemTable 与 Immutable 中的热数据。
2. **Worker 节点（Querier 与 Ingester）**：
   - 收到物理计划后，将计算任务提交到隔离的 **`DATAFUSION_RUNTIME`** 线程池（绝不阻塞 gRPC 或 HTTP 网络线程）；
   - 优先从本地内存/磁盘缓存读取 Parquet 文件，执行过滤、列投影与**第一阶段局部聚合 / 局部 TopK**；
   - 直接把计算产出的 Arrow `RecordBatch` 封装为紧凑的 Arrow IPC 帧通过 Arrow Flight 流式返回给 Leader。
3. **Leader 最终归并**：
   - 以异步流式方式汇聚所有 Querier 和 Ingester 返回的中间 `RecordBatch`，在 `DATAFUSION_RUNTIME` 完成最终全局归并聚合、全局排序与 `LIMIT` 截断，以标准 JSON 或流式 **SSE（Server-Sent Events，服务端单向事件流推送）** 返回前端。

### 流式分页查询（Streaming Search）与超宽时间窗保护

当运维人员在 Web 控制台把时间选择器拉到“过去 30 天”查看日志直方图和明细时，如果等全部 30 天的数千个文件都扫描完才把第一屏数据画出来，用户体验会非常煎熬，而且单次请求持有大量内存也极易超时。

OpenObserve 为此内建了 **分片流式查询（Streaming Search）** 机制：
- Leader 将 30 天的大时间窗按时间倒序切成若干个自适应子区间（例如先查最近 1 小时、再查 1–6 小时、再查 6–24 小时……）；
- 每扫完一个子区间，立即通过 SSE 把该时间段的日志直方图桶计数和最新命中行实时推送给前端渲染；
- 用户在 **1 秒内就能看到最近几个小时的报错趋势与日志明细**，如果此时已经定位到故障原因，点击“取消查询”即可立刻向所有 Querier 广播取消信号，省下后面 29 天的全部计算与 S3 读取开销！

这是一种极具产品同理心的系统设计：用时间分片流式返回，把冷查询的“体感首屏延迟”从十几秒压低到了亚秒级。

---

## 七、查询架构的性能边界与认知闭环

将四级剪枝漏斗（`file_list` 时间/分区 → 32B 转置 SBBF → Tantivy Puffin + `SimpleSelectPruner` → Parquet 页脚统计与列裁剪）与 Arrow Flight 分布式向量化计算结合后，OpenObserve 的查询画像非常鲜明：

- **结构化聚合分析极强**：统计过去 24 小时各接口 P99 耗时、错误率分组排行，只读 2 到 3 列 + SIMD 向量化 + 两阶段聚合，速度和内存效率往往全面碾压 Elasticsearch；
- **高基数精确点查极省**：靠 1 次 8 KB Range GET 的转置 SBBF，在 TB 级历史文件里秒级定位 `trace_id`；
- **最新日志全文检索极快**：靠 Tantivy Puffin + `SimpleSelectPruner` 提前终止，查 7 天近乎等同查 1 分钟。

同时也要清醒地记住它的两个物理边界：
1. **冷数据首次访问有对象存储首字节延迟**：如果目标文件完全未命中本地磁盘/内存缓存，从 S3 建立连接、拉取 Footer 和列块并解压，典型延迟在几百毫秒到数秒之间，无法与本地 NVMe 全内存索引的 10 ms 级点查拼绝对下限。
2. **无索引宽时间窗的前导通配符模糊匹配（如 `WHERE message LIKE '%timeout%'`）依然很重**：当用户对未开启 Tantivy 全文索引的字段做全模糊匹配时，Bloom Filter 和 Min/Max 均无法生效，只能靠多台 Querier 水平并发暴力扫描解压 `message` 列，此时需要合理配置全文索引或缩小时间窗。

至此，单条日志流的“存、写、查、剪枝”已经完全讲透。但 OpenObserve 真正的杀手锏还不止于日志——它用同一套底座同时吃掉了 **Logs、Metrics、Traces 和 RUM** 四大可观测性信号。下一篇，我们揭秘它是如何在统一架构下既不牺牲 Metrics 的极致吞吐，又原生支持 PromQL、链路瀑布流和 GenAI 追踪的：[第 4 篇：Logs / Metrics / Traces / RUM 四维统一 —— 如何在一套底座里融合 SQL、原生 PromQL 与全栈关联](./04-unified-logs-metrics-traces.md)。
