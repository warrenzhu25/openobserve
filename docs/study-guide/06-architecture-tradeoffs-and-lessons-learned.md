# 第 6 章：架构权衡与 Rust 工程启示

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
