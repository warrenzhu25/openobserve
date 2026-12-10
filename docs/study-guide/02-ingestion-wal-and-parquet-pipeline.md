# 第 2 章：写入链路、本地 WAL 与 Parquet 刷盘流水线

## 2.1 写入路径要解决的三大核心矛盾

任何面向对象存储（S3/GCS）的可观测性引擎，在写入端都面临三个互相冲突的工程诉求：

1. **低延迟与高吞吐**：客户端（Fluent Bit、Vector、OpenTelemetry Collector、Prometheus）每秒可能发送数十万条日志或指标，期望写入接口在几毫秒内返回 `200 OK`。
2. **不丢数据（Durability）与实时可查（Freshness）**：如果在内存中攒够 128 MB 再写 S3，进程一旦崩溃就会丢失最近几分钟的数据；同时运维人员刚发完版，希望 1 秒内就能在控制台搜到最新日志，等不到 S3 刷盘完成。
3. **拒绝对象存储小文件灾难**：S3 的写入成本按请求次数计费，且几 KB 的 Parquet 文件既浪费列存压缩率，又会让后续查询的元数据和 I/O 放大百倍。

OpenObserve 的解法是一条经典的 **LSM 风格四级写入流水线**：

```
HTTP / gRPC 写入请求 (JSON / OTLP / Prom Remote Write / Loki / HEC)
    │
    ▼ 1. 协议解码 + VRL 流水线转换 + 动态 Schema 推导与校验
ProcessedBatch (WAL 序列化字节 + Arrow RecordBatch 内存列块)
    │
    ├───────────────────────────────┐
    ▼ 2a. 持久化保底                 ▼ 2b. 实时可见
本地 WAL 文件 (Snappy + CRC32)    内存 Arrow MemTable (分片 RwMap)
    │                               │ 达到大小/时间阈值触发 Rotate
    │                               ▼ 3. 冻结与本地落盘
    │                          Immutable -> 本地 .parquet / .pack 文件
    │                               │
    └──── 进程崩溃时异步回放恢复 ────┘
                                    ▼ 4. 后台批量推送 (job/files/parquet.rs)
                              对象存储 (S3/GCS) + 元数据目录 (file_list) 登记
```

这条链路把“**客户端确认延迟**”和“**对象存储落盘延迟**”彻底解耦：HTTP 请求只需把数据推进 `Writer` 的写入队列并落入本地 WAL + MemTable 即可返回；而把数据打包成 Parquet、构建初始索引、上传 S3 并在 `file_list` 登记，全部交由后台异步线程池完成。

---

## 2.2 多协议接入层与反压保护

OpenObserve 的写入接入层位于 `src/api/ingest/src/request/`（HTTP）和 `src/api/grpc/src/`（gRPC）。打开 `src/api/ingest/src/request/logs/ingest.rs`，可以看到它统一承接了多种工业标准协议：

- **通用 JSON / Bulk / Multi**：兼容 Elasticsearch `_bulk` 与原生 JSON 数组。
- **OTLP（OpenTelemetry Protocol）**：同时支持 HTTP Protobuf（`application/x-protobuf`）、HTTP JSON 与 gRPC，并在 `otlp_utf8.rs` 中专门处理非法 UTF-8 字节清洗。
- **生态兼容协议**：Splunk HEC（`hec_collector.rs`）、Grafana Loki Push（`loki.rs`）、AWS Kinesis Firehose、GCP Pub/Sub、Datadog（`datadog.rs`）。

在进入核心存储前，写入链路设置了三道**防雪崩熔断器（Circuit Breaker）**，一旦触发直接返回 `503 Service Unavailable`，让上游采集器退避重试，保护节点不发生 OOM 或磁盘打满：

1. **内存熔断器（`src/ingester/src/memory_breaker.rs`）**：监控进程 RSS 与内存预算。
2. **MemTable 配额检查（`src/ingester/src/writer.rs:70-79`）**：比对 `INGEST_MEMTABLE_ARROW_BYTES` 指标与 `memory_budget().quota(MemoryConsumer::MemTable)`。
3. **磁盘空间熔断器（`src/ingester/src/writer.rs:86-115`）**：读取每 60 秒更新一次的原子指标 `NODE_DISK_TOTAL` / `NODE_DISK_USAGE`（避免在热路径上频繁执行 `statvfs` 系统调用），支持按百分比（如阈值 90 表示已用超 90% 熔断）或绝对剩余 MB 数（阈值大于等于 100 时按 MB 判定）触发熔断。

```rust
// 文件: src/ingester/src/writer.rs:70-79
// 检查所有 MemTable 占用的 Arrow 内存总量是否超过预算配额
pub fn check_memtable_size() -> Result<()> {
    let cur_mem = metrics::INGEST_MEMTABLE_ARROW_BYTES
        .with_label_values::<&str>(&[])
        .get();
    if cur_mem >= memory_budget().quota(MemoryConsumer::MemTable) as i64 {
        Err(Error::MemoryTableOverflowError {})
    } else {
        Ok(())
    }
}
```

---

## 2.3 动态 Schema 推导与防护边界

日志和链路数据天然是半结构化的（Schema-less），用户随时可能在 JSON 里新增一个字段。OpenObserve 并不要求用户提前建表，而是在写入时通过 `src/schema/src/lib.rs` 自动推导并演进 Arrow Schema：

1. **字段类型推导**：调用 `infer_json_schema_from_map` 扫描每批 JSON 记录，映射为 Arrow 的 `Int64`、`Float64`、`Boolean`、`Utf8` 等基础类型，并自动补充内部系统列：`_timestamp`（微秒级时间戳）、`_o2_id`（基于雪花算法 `SnowflakeIdGenerator` 生成的唯一行 ID）、`_o2_ingest_ts`（服务端入库时间）等（见 `src/schema/src/lib.rs:25-29`）。
2. **时间窗口策略丢弃（Window Discard）**：为了防止客户端时钟错乱写入 1970 年或 2099 年的脏数据导致创建海量无效历史分区，OpenObserve 强制校验 `ZO_INGEST_ALLOWED_UPTO` 和 `ZO_INGEST_ALLOWED_IN_FUTURE`。超窗数据会被**策略性丢弃**而不影响同批次其他合法记录（`src/schema/src/lib.rs:70-91`）。
3. **宽表爆炸防护（Columns Limit）**：如果业务日志把动态 UUID 当成了 JSON Key，会导致 Parquet 出现几万列从而撑爆内存。`check_request_columns_limit` 会直接拦截超过 `ZO_COLS_PER_RECORD_LIMIT` 的记录（`src/schema/src/lib.rs:102-123`）：

```rust
// 文件: src/schema/src/lib.rs:102-123
pub fn check_request_columns_limit(
    org_id: &str,
    stream_type: StreamType,
    stream_name: &str,
    num_fields: usize,
) -> Result<(), anyhow::Error> {
    if num_fields <= get_config().limit.req_cols_per_record_limit {
        return Ok(());
    }
    // 累加 Prometheus 写入错误指标，方便定位异常业务流
    metrics::INGEST_ERRORS
        .with_label_values(&[
            org_id,
            stream_type.as_str(),
            stream_name,
            SCHEMA_CONFORMANCE_FAILED,
        ])
        .inc();
    Err(get_request_columns_limit_error(
        &format!("{org_id}/{stream_type}/{stream_name}"),
        num_fields,
    ))
}
```

---

## 2.4 分片 Writer、预构建 Batch 与双写架构

进入 `src/ingester/` 后，OpenObserve 做了两个非常漂亮的性能优化：

### 优化一：把 CPU 密集型转换移出消费循环（`ProcessedBatch`）

在早期的写入引擎设计中，往往是把原始 JSON 扔进 `mpsc` 通道，让单个消费协程既做 JSON 转 Arrow 又做磁盘 WAL 写。这样一来，单条流就会卡在单个 CPU 核的序列化速度上。

OpenObserve 在 `src/ingester/src/lib.rs:77-88` 引入了 `ProcessedBatch`：HTTP 工作线程并发把 JSON 提前转换成 **WAL 序列化字节** 和 **Arrow `RecordBatch`**，消费循环只负责纯顺序 I/O 与内存追加：

```rust
// 文件: src/ingester/src/lib.rs:77-88
/// 预处理完成的写入批次：把 CPU 密集的 JSON -> Arrow 转换移出单一消费循环，
/// 让后台 Writer 专注于顺序 WAL 写入与 MemTable 追加。
pub struct ProcessedBatch {
    /// 原始条目元数据
    pub entries: Vec<Entry>,
    /// 已序列化的 WAL 字节块
    pub bytes_entries: Vec<Vec<u8>>,
    /// 已构建好的 Arrow RecordBatch，可直接供内存实时查询
    pub batch_entries: Vec<Arc<entry::RecordBatchEntry>>,
    /// 序列化后的 WAL 字节总大小（用于判断是否触发文件轮转）
    pub entries_wal_size: usize,
    /// Arrow 内存占用总大小（用于判断 MemTable 配额与轮转）
    pub entries_arrow_size: usize,
}
```

### 优化二：分桶 Writer 消除全局锁竞争

在 `src/ingester/src/writer.rs:49-67` 中，全局 `WRITERS` 被拆分成多个桶（`Vec<RwMap<WriterKey, Arc<Writer>>>`），通过 `get_table_idx` 按 `org_id` + `stream_name`（或 `thread_id` + `stream_name`）做 64 位哈希分片，并支持给超大流量流分配独立桶（`MEM_TABLE_INDIVIDUAL_STREAMS`）：

```rust
// 文件: src/ingester/src/writer.rs:59-67
pub struct Writer {
    idx: usize,
    key: WriterKey,
    wal: Arc<RwLock<WalWriter>>,      // 本地 WAL 顺序写句柄
    memtable: Arc<RwLock<MemTable>>,  // 内存活跃列存表（支持热查）
    next_seq: AtomicU64,              // 无锁单调递增序列号
    created_at: AtomicI64,            // 创建时间（用于 TTL 超时强制轮转）
    // mpsc 异步通道：串联 Produce（写入）、Rotate（冻结轮转）、Close（关闭）三种信号
    write_queue: Arc<mpsc::Sender<(WriterSignal, crate::ProcessedBatch, bool)>>,
}
```

---

## 2.5 本地 WAL 格式：Snappy 帧压缩 + CRC32 校验

打开 `src/wal/src/writer.rs:116-171`，可以看到 OpenObserve 的本地 WAL 文件设计得极其紧凑、自包含且零外部依赖：

- **文件头**：写入魔数 `FILE_TYPE_IDENTIFIER_WITH_HEADER` + 4 字节大端序 Header 长度 + 序列化 Header，并立即 `sync_all()` 确保文件头落盘。
- **记录帧格式**：每条写入块（Chunk）采用 **`[4 字节 CRC32 校验和][4 字节压缩后长度][Snappy Frame 压缩负载]`** 的布局。
- **缓冲区复用与防膨胀**：每次 `write()` 复用 `self.buffer`，并调用 `self.buffer.shrink_to(super::SOFT_MAX_BUFFER_LEN)`，防止偶发超大请求把缓冲区永久撑大。

```rust
// 文件: src/wal/src/writer.rs:116-171
    pub fn write(&mut self, data: &[u8]) -> Result<()> {
        self.buffer.clear();
        // 如果之前某个超大 batch 撑大了 buffer，这里自动缩回软上限，防止常驻内存泄漏
        self.buffer.shrink_to(super::SOFT_MAX_BUFFER_LEN);

        let uncompressed_len = data.len();
        u32::try_from(uncompressed_len).context(EntrySizeTooLargeSnafu {
            actual: uncompressed_len,
        })?;

        // 先占位 8 字节（4B checksum + 4B compressed_len），压缩完后再回填
        self.buffer
            .write_u64::<BigEndian>(0)
            .expect("cannot fail to write to buffer");

        // 一遍流式完成 Snappy 帧压缩 + CRC32 计算，避免二次内存遍历
        let mut encoder = snap::write::FrameEncoder::new(HasherWrapper::new(&mut self.buffer));
        encoder.write_all(data).context(UnableToCompressDataSnafu)?;
        let (checksum, buf) = encoder
            .into_inner()
            .expect("cannot fail to flush to a Vec")
            .finalize();

        let compressed_len = buf.len() - std::mem::size_of::<u64>();
        let compressed_len = u32::try_from(compressed_len).context(EntrySizeTooLargeSnafu {
            actual: compressed_len,
        })?;

        // 回到偏移 0 处回填 BigEndian 校验和与压缩长度
        let mut buf = std::io::Cursor::new(buf);
        buf.set_position(0);
        buf.write_u32::<BigEndian>(checksum).context(WriteChecksumSnafu)?;
        buf.write_u32::<BigEndian>(compressed_len).context(WriteLengthSnafu)?;

        let buf = buf.into_inner();
        let bytes_written = buf.len();
        self.f.write_all(buf).context(WriteDataSnafu)?;

        self.bytes_written += bytes_written;
        self.uncompressed_bytes_written += uncompressed_len;
        self.synced = false;
        Ok(())
    }
```

当节点意外崩溃重启时，`ingester::init()`（`src/ingester/src/lib.rs:124-142`）会在后台异步扫描 `wal` 目录，校验 CRC32 并回放所有尚未持久化为 Parquet 的 WAL 文件。注意代码里的一句关键注释：`Wal directory can have millions of files. Hence scanning must happen in async context to avoid blocking ingestion path.`——即使本地堆积了大量 WAL 文件，异步回放也不会卡死新流量的接入。

---

## 2.6 从 MemTable 到 Immutable 再到对象存储

MemTable 不会无限增长。在两种条件下会触发 **轮转（Rotate）**：

1. **容量触发**：单个 Writer 的 Arrow 字节数或 WAL 大小达到阈值。
2. **时间触发（TTL）**：`ingester::init()` 启动的后台定时任务每隔 `max_file_retention_time` 秒调用 `writer::check_ttl()`（`src/ingester/src/lib.rs:145-156`），强制轮转长时间未写满的冷流，保证数据尽快落盘上云。

轮转之后的生命周期分为清晰的 3 步：

1. **冻结为 `Immutable`（`src/ingester/src/immutable.rs:39-87`）**：旧的 MemTable 被移入全局 `IMMUTABLES` 映射表，新的写入立刻切到全新 MemTable。冻结期间，查询端调用 `read_from_immutable()` 依然可以无缝读到这些内存中的 `RecordBatch`，并通过 `memtable_ids` 去重，确保数据在“活跃 MemTable -> Immutable -> 磁盘 Parquet”状态切换瞬间既不漏读也不重读。
2. **本地落盘为 Parquet / Pack 文件（`src/ingester/src/lib.rs:170-193`）**：由 `mem_dump_thread_num` 个工作协程消费路径队列，调用 `immutable::persist_table()` 将内存中的 Arrow `RecordBatch` 编码写入本地 `.tmp` 文件，写完后通过原子 `fs::rename` 改名为 `.parquet`（`src/ingester/src/immutable.rs:115-120`），再删除对应的旧 WAL 文件。
3. **批量推送至对象存储并登记元数据（`src/jobs/src/job/files/parquet.rs:77-180`）**：
   - `file_move_thread_num` 个上传工作协程定时扫描本地 Parquet 文件。
   - **关键防孤儿检查（`src/jobs/src/job/files/parquet.rs:142-149`）**：每次上传前先调用 `infra::file_list::health_check().await` 检查元数据 DB 是否健康。如果 DB 宕机，宁可暂缓上传，也绝不把无法登记到 `file_list` 的“孤儿文件”扔进 S3。
   - 上传 S3 前，还会根据流配置按需合并同分区的本地小文件、生成初始 Tantivy/Bloom 索引，最后执行：`PUT 对象存储 -> 写入 file_list 元数据 -> 删除本地 Parquet 文件`。

```rust
// 文件: src/jobs/src/job/files/parquet.rs:142-158
        // 关键防呆：上传对象存储前先探测元数据 DB 健康状态，
        // 避免 DB 不可用时在 S3 留下大量无法被查询发现的“孤儿文件”
        if let Err(e) = infra::file_list::health_check().await {
            log::error!(
                "[INGESTER:JOB] DB health check failed, skip uploading to avoid orphaned files in object store: {e}"
            );
            continue;
        }

        if let Err(e) = scan_pending_delete_files().await {
            log::error!("[INGESTER:JOB] Error scan pending delete files: {e}");
        }
        if let Err(e) = scan_wal_files(tx.clone()).await {
            log::error!("[INGESTER:JOB] Error prepare parquet files: {e}");
        }
```

---

## 小结

通过把写入拆成 **“前置转换 -> 本地 Snappy WAL + Arrow MemTable -> 冻结 Immutable -> 本地原子落盘 Parquet -> DB 健康检查后批量上传 S3”** 这条流水线，OpenObserve 同时拿到了高写入吞吐、崩溃可恢复、秒级实时可查和对象存储友好四大特性。

数据已经静静地躺在 S3 的 Parquet 文件和 Ingester 的内存里了。下一章，我们来看当用户敲下一条 SQL 或 PromQL 时，OpenObserve 如何借助 **Apache DataFusion** 和 **Arrow Flight** 把它极速算出来。继续阅读 [第 3 章：DataFusion 查询引擎、SQL/PromQL 与分布式执行](./03-datafusion-query-engine-and-sql-promql.md)。
