# 第 4 章：索引、布隆过滤器与后台 Compaction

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
