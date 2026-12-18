# 第 2 篇：高吞吐写入管线 —— WAL、内存批缓冲、流式 Parquet 落盘与数据不丢保障

上一篇末尾，我们留下了一个所有对象存储数据库都必须直面的尖锐矛盾：

- **对象存储的脾气**：单次 `PUT` 延迟在 30 ms 至 100 ms，按请求次数计费，严禁高频写入几 KB 的小文件，只喜欢几十 MB 到几百 MB 的大块顺序上传。
- **可观测性写入的现实**：成百上千台业务机器上的采集代理（如 Fluent Bit、Vector、OpenTelemetry Collector、Prometheus）每秒都在疯狂发送成千上万批日志和指标，要求接口在 **几毫秒内返回 `200 OK`**；同时运维人员刚发布新版本，希望 **1 秒之内** 就能在控制台搜到刚打出来的最新报错日志；更关键的是，哪怕写入节点突然进程崩溃，已经返回 `200 OK` 的数据也绝不能凭空蒸发。

如果直接写 S3，吞吐暴跌且小文件爆炸；如果只在内存攒够 128 MB 再写 S3，进程一崩就丢几分钟数据且热数据不可查。这一篇，我们就完整拆解 OpenObserve 是如何用一套 **LSM 风格四级写入流水线**，在“高吞吐、低延迟、不丢数据、实时可查、拒绝小文件”五个互相冲突的目标之间走钢丝并全部拿下的。

---

## 一、零门槛前置知识：现代写入引擎的三块基石

如果你没有读过 RocksDB（高性能嵌入式键值存储引擎）或 LSM-Tree（Log-Structured Merge-Tree）论文，先通过三个日常比喻建立核心直觉：

### 1. WAL（Write-Ahead Log，预写式日志）

把 WAL 想象成超市收银台的**连续流水纸带**。高峰期顾客排长队结账，收银员绝不会每卖出一瓶矿泉水就跑去大仓库把库存总账本翻出来改一遍（太慢），而是先把交易流水飞快地顺序打印在纸带上，同时在脑子/收银机内存里记一笔账，立刻放行下一位顾客。哪怕突然停电，来电后只要把流水纸带从头重放一遍，就能把没来得及同步进大仓库的账目分毫不差地恢复回来。因为 WAL 只做**纯顺序追加写磁盘**，几乎没有随机寻道开销，吞吐极高。

### 2. MemTable（活跃内存表）与 Immutable（冻结只读表）

数据写进 WAL 保底后，会同步写入内存中的 **MemTable**（在 OpenObserve 中，MemTable 底层直接存储 **Apache Arrow `RecordBatch`**——由多列等长数组组成的内存列式数据批次）。为什么还要再分一个 **Immutable** 阶段？

想象一下：当 MemTable 写满 64 MB 需要编码成 Parquet 写到磁盘时，编码和 Zstd 压缩可能需要几百毫秒。如果直接锁住 MemTable 等它刷完盘，这几百毫秒内所有新的 HTTP 写入请求都会被卡死！

LSM-Tree 的经典解法是**瞬间冻结切换**：把写满的旧 MemTable 标记为只读的 `Immutable` 移交后台异步刷盘，同时在微秒级新建一个空的活跃 MemTable 立刻承接新流量。冻结期间，查询请求依然可以无锁/共享读到 `Immutable` 里的数据，写入和查询都完全不被阻塞。

### 3. 动态 Schema 演进（Schema-on-Write）

业务研发打印 JSON 日志向来自由奔放：今天只有 `user_id` 和 `message`，明天上线新需求多了一个 `coupon_id`，后天某个旧模块把 `latency` 从整数 `120` 改成了字符串 `"120ms"`。在关系型数据库里，这需要提前停机或执行 `ALTER TABLE`；在日志引擎里，必须在写入路径上自动识别新增字段、合并类型演进，同时还要严防死守，绝不能让某条畸形日志把整个集群的内存撑爆。

---

## 二、竞品写入路径对比：为什么 OpenObserve 不必强制外挂 Kafka？

面对每秒数十万条日志的洪峰写入，不同开源方案的写入代价差异巨大：

- **Elasticsearch**：每批文档进来，先写 Translog（WAL），再进内存缓冲，默认每秒执行一次 `Refresh`（刷新）生成新的 Lucene Segment（不可变索引分段）供搜索。为了维持近实时检索，写入节点必须同步扛住 **全字段分词、倒排索引构建、DocValues 生成、后台 Segment Merge 和 JVM 垃圾回收**。生产环境高吞吐写入时，CPU 往往率先被建索引打满，不得不额外在前面架设一套庞大的 Kafka（分布式消息队列）+ Logstash 集群削峰填谷。
- **ClickHouse**：写入吞吐极高，但强依赖客户端自己攒成大批量（或开启 `async_insert` 服务端异步攒批）再提交；如果成百上千台业务机直接高频小批量同步直写，ClickHouse 很快会触发著名的 `Too many parts` 异常甚至拒绝写入。
- **OpenObserve**：写入热路径只做轻量级 JSON 解析、Schema 校验、Snappy 压缩写 WAL 和内存 Arrow 追加，**把耗时的 Parquet 编码、大文件合并和重型索引构建全部推迟到后台异步执行**。单节点在轻量编码下即可承受高并发日志解析与缓冲，中小规模部署无需外挂 Kafka 即可直连采集器。

| 维度 | Elasticsearch | ClickHouse | Grafana Loki | OpenObserve |
| :--- | :--- | :--- | :--- | :--- |
| 写入前置削峰依赖 | 生产常需 Kafka + Logstash | 需客户端攒批或 `async_insert` | 需 Promtail/Alloy（Grafana 采集代理）缓冲 | 内置本地 WAL + 内存背压熔断 |
| 写入端 CPU 消耗 | 极高（全字段分词建倒排） | 中低（主键排序 + 压缩） | 低（按标签分桶压纯文本） | 低（轻量 Snappy + Arrow 追加） |
| 动态 JSON 字段演进 | 支持，但易触发 Mapping 爆炸 | 较严格，JSON 列调优复杂 | 无结构化 Schema | 自动推导合并 + 宽表硬上限保护 |
| 刚写入的数据可见性 | 默认 1 秒后（Refresh） | 立即（本地 Part） | 立即（查 Ingester 内存） | 立即（查询双路合并 MemTable/Immutable） |

---

## 三、LSM 风格四级写入流水线全景

在 OpenObserve 中，一条日志或指标从客户端发出到最终安稳躺进 S3，会穿过一条极其规整的**四级异步解耦流水线**：

```text
  HTTP / gRPC 请求 (JSON / OTLP / PromRW / Loki / Splunk HEC / Datadog)
                              |
                              v
   [ 阶段 1: 多协议接入 + 三道熔断 + VRL 清洗 + 动态 Schema 校验 ]
                              |
     (HTTP 工作线程并发提前构建 ProcessedBatch: WAL 字节 + Arrow 列块)
                              |
              +---------------+---------------+
              | (2a 持久化保底)                | (2b 秒级实时可见)
              v                               v
     [ 本地分片 WAL 文件 ]            [ 内存 Arrow MemTable ]
     (Snappy 帧压缩 + CRC32)          (分桶 RwMap 消除锁竞争)
              |                               |
              |                               | 达大小阈值或 TTL 超时
              |                               v
              |                  [ 阶段 3: 瞬间冻结为 Immutable ]
              |                               |
              |                               | 后台 mem_dump 线程池
              |                               v
              |                [ 本地原子落盘: .tmp -> .parquet/.pack ]
              |                               | (落盘成功后清理对应 WAL)
              +-- 进程崩溃重启时异步回放恢复 ---+
                                              |
                                              v
     [ 阶段 4: 后台批量推送 (每 ZO_FILE_PUSH_INTERVAL 秒扫描) ]
     DB 健康检查(防孤儿) -> 本地小文件预合并 -> PUT S3 -> 登记 file_list
```

> **图注（首次出现术语速览）**：`RwMap`（基于读写锁的并发哈希表）；`TTL`（Time To Live，生存时间，超时即触发轮转落盘）。

这条流水线最核心的设计思想是**把“客户端响应延迟”与“对象存储落盘延迟”彻底解耦**：
- **同步快路径（阶段 1 + 阶段 2）**：耗时仅几毫秒，数据安全写入本地 WAL 缓冲并进入内存 MemTable 后，立即返回 `200 OK`。
- **异步刷盘路径（阶段 3 + 阶段 4）**：完全在后台线程池运行，积攒足够大的数据块再打包上传 S3，既榨干了列存压缩率，又把 S3 PUT 请求费压到了最低。

下面我们逐个阶段拆解藏在里面的硬核工程细节。

---

## 四、阶段 1：多协议接入、三道熔断器与动态 Schema 防护

### 1. 工业级多协议全覆盖

OpenObserve 的接入层（Axum HTTP + Tonic gRPC）原生兼容几乎所有主流可观测性采集生态，团队无需更换现有采集 Agent：
- **日志协议**：原生 JSON / Multi / Elasticsearch `_bulk`、OTLP（HTTP Protobuf 二进制序列化 / HTTP JSON / gRPC，内建非法 UTF-8 字符编码字节清洗防止解析崩溃）、Splunk HEC、Grafana Loki Push、AWS Kinesis Firehose（云流式投递服务）、GCP Pub/Sub（云消息队列）、Datadog Logs。
- **指标协议**：Prometheus Remote Write（Snappy 压缩 Protobuf）、OTLP Metrics。
- **链路与前端**：OTLP Traces、RUM 浏览器/移动端遥测上报。

### 2. 三道防雪崩熔断器（Circuit Breakers）

当突发流量（如线上服务死循环疯狂打错误日志，瞬间暴涨 50 倍）袭来时，最差的结局不是丢弃部分请求，而是写入节点被活活撑爆 OOM 或把本地磁盘写满导致整个进程挂死、连带影响其他健康租户。

OpenObserve 在进入核心写入缓冲前设置了三道硬防线，任意一道触发立即返回 **`HTTP 503 Service Unavailable`**（服务暂不可用，指示客户端稍后退避重试），把反压（Backpressure）精准传递回上游采集器（Fluent Bit / Vector 会自动在本地队列退避重试）：

1. **进程级 RSS 内存熔断器（`ZO_MEMORY_CIRCUIT_BREAKER_ENABLED`，默认 `false`，生产建议开启）**：实时监控进程实际物理内存占用，超过 `ZO_MEMORY_CIRCUIT_BREAKER_RATIO`（默认 `90`%）时触发熔断，回落至释放阈值以下后自动恢复。
2. **MemTable 配额熔断器（默认常驻启用）**：检查全局原子指标 `INGEST_MEMTABLE_ARROW_BYTES`（所有活跃与冻结 MemTable 占用的 Arrow 字节总量）是否超过内存预算分配给 `MemoryConsumer::MemTable` 的配额。
3. **零系统调用开销的磁盘空间熔断器（`ZO_DISK_CIRCUIT_BREAKER_ENABLED`，默认 `false`，生产建议开启）**：如果每次 HTTP 写入都调用一次操作系统 `statvfs`（查询挂载文件系统磁盘容量的系统调用）检查本地 WAL 磁盘剩余空间，高并发下系统调用开销会非常可观。OpenObserve 的解法是后台每 **60 秒**异步刷新一次原子计数器 `NODE_DISK_TOTAL` 与 `NODE_DISK_USAGE`，写入热路径只做一次无锁原子读；阈值由 `ZO_DISK_CIRCUIT_BREAKER_THRESHOLD`（默认 `90`）控制：取值 `< 100` 时按已用百分比判定（如 `90` 即磁盘已用超过 90% 触发熔断）；取值 `≥ 100` 时按绝对剩余空间 MB 数判定。

### 3. 动态 Schema 推导与两大“防脏数据”护栏

每批 JSON 进来后，Schema 引擎自动扫描所有键值对，推导对应的 Apache Arrow 数据类型（`Int64`、`Float64`、`Boolean`、`Utf8` 等），并自动注入内部系统列：
- **`_timestamp`**（`Int64`，微秒级 UTC 协调世界时时间戳）：全局时间分区与排序基准；
- **`_o2_id`**（基于雪花算法 `SnowflakeIdGenerator` 生成的全局唯一行 ID）：用于精准分页与去重；
- **`_o2_ingest_ts`**：服务端实际入库时间，便于排查采集端日志延迟。

同时，针对生产环境最常见的两类“毒药日志”，OpenObserve 在入库第一关就设立了铁律：

- **护栏一：时间窗口策略丢弃（Window Discard）**
  业务服务器时钟同步失败时，经常会写出 `1970-01-01` 或 `2099-12-31` 的脏时间戳。如果不加拦截，一条脏日志就会在对象存储和 `file_list` 里凭空创建出一个跨越百年的畸形历史分区！OpenObserve 强制校验两条时间边界：
  - `ZO_INGEST_ALLOWED_UPTO`（默认 **5 小时**）：早于当前时间 5 小时的陈旧记录被策略性丢弃（批量历史补录时可临时调大）；
  - `ZO_INGEST_ALLOWED_IN_FUTURE`（默认 **24 小时**）：超前当前时间 24 小时的未来记录被策略性丢弃。
  并且采用**记录级隔离丢弃**——同批次里的其他合法日志照常入库，绝不因为一条脏时间把整批请求全部拒掉。
- **护栏二：宽表爆炸防护、嵌套拍平与类型冲突演进**
  如果某段业务代码把动态请求 ID 或用户 UUID（通用唯一识别码）当成了 JSON 的 Key（例如 `{"req_9f8a21...": "ok"}`），几分钟内就会制造出数万个列名，瞬间撑爆 Schema 缓存和 Parquet Footer。OpenObserve 强制执行 `ZO_COLS_PER_RECORD_LIMIT`（默认 **1,000 列**），单条记录字段数超限直接拦截并累加 `INGEST_ERRORS`（标签 `SCHEMA_CONFORMANCE_FAILED`）；同时按 `ZO_INGEST_FLATTEN_LEVEL`（默认 **3 层**）拍平嵌套 JSON，更深层结构自动序列化为 JSON 字符串保留。
  针对前文提到的字段类型冲突（如 `latency` 昨天是 `120` 今天变成 `"120ms"`）：在写入期 Schema 校验阶段，系统会尝试按已有列类型做安全转换或在开启宽化演化时将新文件列类型宽化为 `Utf8` 字符串；若遇到无法兼容的脏值则拒绝该记录并计入错误指标；跨文件查询时 DataFusion 再按宽化后的并集类型统一读取。此外，写入协议整体遵循 **At-least-once（至少一次）** 语义——当客户端遇到 `503` 或网络超时重试时，可能产生重复记录，需要业务侧幂等或利用 `_o2_id` 区分。

---

## 五、阶段 2：并发预处理、分桶 Writer 与本地 WAL 物理剖析

通过第一关后，数据正式进入 Ingester 核心引擎。这里藏着 OpenObserve 写入吞吐远超同类开源项目的三个杀手锏。

### 杀手锏一：`ProcessedBatch` 把 CPU 密集型转换移出串行消费循环

早期的写入引擎通常这样写：HTTP 协程收到原始 JSON 字符串后，直接扔进一个 `mpsc`（Multi-Producer, Single-Consumer，多生产者单消费者）通道，让后台唯一的消费协程负责把 JSON 转成 Arrow、压缩序列化，再写 WAL 和 MemTable。这种写法的致命瓶颈在于——**单条高流量 Stream 会彻底卡死在单个 CPU 核的 JSON 解析速度上**！

OpenObserve 反其道而行之：在多线程 HTTP/gRPC 工作线程上，并发把每批数据提前组装成 **`ProcessedBatch`**，里面同时包含：
- `bytes_entries`：已经序列化好的 WAL 字节块；
- `batch_entries`：已经构建完成的 Apache Arrow `RecordBatch` 内存列块；
- `entries_wal_size` 与 `entries_arrow_size`：预先计算好的精确字节数。

然后才把 `ProcessedBatch` 送进目标 Writer 的 `mpsc` 通道。这样一来，后台消费循环彻底摆脱了重 CPU 编解码，只需要做**纯内存指针追加和纯磁盘顺序追加**，单流吞吐瞬间提升数倍！

### 杀手锏二：分桶 `WRITERS` 彻底消除全局锁竞争

如果全进程只有一张全局哈希表存放所有流的 `Writer`，成百上千个并发写入协程在查找或创建 Writer 时就会在全局锁上撞成一团。

OpenObserve 把全局 `WRITERS` 拆分成多个独立分片桶（`Vec<RwMap<WriterKey, Arc<Writer>>>`），写入时按 `org_id` + `stream_name`（或结合线程 ID）计算 64 位哈希落入对应桶中。对于流量极其庞大的超级大流（例如全公司核心 API 网关日志），还支持将其隔离到独立的专属桶（`MEM_TABLE_INDIVIDUAL_STREAMS`），防止一条巨无霸流影响同桶其他小流的写入延迟。

每个 `Writer` 内部包含极其简洁的核心状态：
- `wal: Arc<RwLock<WalWriter>>`（线程安全共享读写锁包装的本地 WAL 顺序写句柄）；
- `memtable: Arc<RwLock<MemTable>>`：内存活跃列存表；
- `next_seq: AtomicU64`：无锁单调递增序列号；
- `created_at: AtomicI64`：创建时间（用于 TTL 超时强制轮转）；
- `write_queue: mpsc::Sender<(WriterSignal, ProcessedBatch, bool)>`：串联 `Produce`（写入）、`Rotate`（冻结轮转）、`Close`（关闭）三种状态信号，保证同一个 Writer 内的写入与轮转严格有序、零竞态。

### 杀手锏三：紧凑自包含的本地 WAL 物理格式

打开 OpenObserve 的本地 WAL 文件，你会发现它设计得像瑞士军刀一样紧凑、自包含且零外部依赖：

```text
  本地 WAL 文件物理字节布局:
  +----------------------------------------------------------------+
  | 文件头 (创建时立即 sync_all() 确保落盘):
  |   [ Magic ] [ 4B BigEndian Header 长度 ] [ 序列化 Header ]
  +----------------------------------------------------------------+
  | 记录帧 0:
  |   [ 4B CRC32 校验 ] [ 4B 压缩后长度 ] [ Snappy Frame 负载 ... ]
  +----------------------------------------------------------------+
  | 记录帧 1:
  |   [ 4B CRC32 校验 ] [ 4B 压缩后长度 ] [ Snappy Frame 负载 ... ]
  +----------------------------------------------------------------+
  | ... (持续顺序追加，直到达大小阈值或 TTL 触发 Rotate)
  +----------------------------------------------------------------+
```

> **图注（首次出现术语速览）**：`sync_all()`（强制将文件内容与元数据同步刷落物理磁盘）；`BigEndian`（大端字节序，高位字节存于低地址，常用于网络协议与文件头）。

写入每一帧数据时，有三个教科书级的系统工程细节：
1. **单遍流式压缩 + CRC32 校验**：先在复用的缓冲区头部预留 8 字节占位（4B 校验和 + 4B 压缩长度），然后把 `Snappy FrameEncoder` 套在一个自定义的 `HasherWrapper` 上，数据只需在内存里流过**一遍**，同时完成 Snappy 压缩和压缩字节流的 CRC32 摘要计算，写完后回到偏移 `0` 处按大端序回填校验和与长度，彻底消除二次内存遍历。
2. **缓冲区复用但强制 `shrink_to` 防“峰值记忆”**：如果某次写入偶发来了一个 50 MB 的超大批次，复用的 `Vec<u8>` 缓冲区会被瞬间撑大到 50 MB；而 Rust 的 `Vec::clear()` 只清零长度、**绝不释放底层容量**！如果不做处理，几百个 Writer 很快会造成几十 GB 的隐性内存滞留。OpenObserve 在每次 `write()` 开头都调用 `self.buffer.shrink_to(SOFT_MAX_BUFFER_LEN)`，用一行代码根除了长尾大包导致的堆内存膨胀。
3. **Ack（写入确认应答）时机与 `ZO_WAL_FSYNC_DISABLED` 的持久性权衡（极其重要）**：
   - **默认同步写 WAL 后返回 `200 OK`**：默认 `ZO_WAL_WRITE_QUEUE_ENABLED=false`，HTTP 请求会等待 WAL 写入完成再返回 `200 OK`（若显式开启异步写队列模式，则入队即返回，吞吐更高但崩溃丢失窗口更大）。
   - **默认关闭每帧 `fsync`（强制内核将文件脏页刷入物理磁盘的系统调用，`ZO_WAL_FSYNC_DISABLED=true`）**：因为单机普通 SSD 的每秒 `fsync` 次数有限，如果每批日志都同步 `fsync`，写入吞吐会大幅下降。默认模式下仅文件头与轮转关闭时强制刷盘，常规帧依赖操作系统 Page Cache 顺序刷盘——在进程崩溃但宿主机未断电时，已 `write()` 进内核的数据均可回放恢复（但用户态 `ZO_WAL_WRITE_BUFFER_SIZE=16 KB` 缓冲中尚未提交给内核的尾部字节在 `SIGKILL` 强杀瞬间可能丢失）。
   - **宿主机物理断电场景**：在 `ZO_WAL_FSYNC_DISABLED=true` 时，内核缓冲区里最近几百毫秒到几秒的字节存在丢失窗口；且 Ingester 之间**不复制 WAL**，若本地盘彻底损坏则未上传数据会丢失。对金融审计等强持久性场景，可设 `ZO_WAL_FSYNC_DISABLED=false` + `ZO_WAL_DEDICATED_RUNTIME_ENABLED=true`，并配合 StatefulSet 持久卷 PVC 与上游采集器本地磁盘重试队列。

当节点意外重启时，`ingester::init()` 会在**后台异步上下文**扫描 `wal` 目录，逐帧校验 CRC32（自动截断尾部未写完的半截损坏帧），把所有尚未落盘为 Parquet 的数据重新恢复并推送到 S3。哪怕本地 WAL 目录因为长期故障积压了上百万个文件，异步回放机制也绝不会卡住新流量的正常接入。

---

## 六、阶段 3 与 阶段 4：冻结落盘、S3 推送与热冷交界“零重零漏”

### 1. 触发轮转（Rotate）的双条件

MemTable 不会无限制停留在内存里。以下任意一个条件满足时，系统立即向 Writer 发出 `Rotate` 信号：
- **容量触发**：单个 MemTable 内存大小达到 `ZO_MAX_FILE_SIZE_IN_MEMORY`，或对应 WAL 文件磁盘大小达到 `ZO_MAX_FILE_SIZE_ON_DISK`（两者默认均为 `0`，系统自动按 `ZO_MEM_TABLE_MAX_SIZE / 4` 动态推导并钳位在 **32 MB 至 512 MB** 之间）。
- **时间触发（TTL）**：后台定时巡检任务每隔 **`ZO_MAX_FILE_RETENTION_TIME`（默认 600 秒）** 调用 `writer::check_ttl()`，强制轮转长时间未写满的冷流，保证冷门流的数据也能按时落盘上云，不会无限期滞留在本地。

### 2. 三步安全落盘与“防孤儿文件”机制

轮转之后的数据经历三个严丝合缝的步骤：

1. **瞬间冻结为 `Immutable`**：旧 MemTable 被移入全局 `IMMUTABLES` 映射表，新写入立刻切入全新 MemTable。
2. **本地原子编码落盘**：由 `mem_dump_thread_num` 个后台协程消费路径队列，将 `Immutable` 里的多个 Arrow `RecordBatch` 合并编码为本地 `.tmp` 临时文件（Parquet 或多个冷小流合并打包的 Pack 格式）。只有当整个文件完整写入并刷盘后，才调用操作系统原子 **`fs::rename`** 将 `.tmp` 改名为正式的 `.parquet` 文件，随后才安全删除对应的旧 WAL 文件。如果在编码中途断电，重启时 `.tmp` 会被忽略，原始 WAL 依然完好无损。
3. **后台批量推送 S3 与元数据登记**：
   上传协程每隔 **`ZO_FILE_PUSH_INTERVAL`（默认 2 秒）** 扫描本地已落盘的 Parquet 文件，执行以下严格顺序：
   - **关键防呆：先做元数据 DB 健康检查（`file_list::health_check()`）**！如果此时元数据数据库（如 PostgreSQL）宕机或网络中断，上传任务宁可暂缓推送、让文件继续安全地待在 Ingester 本地盘上，从而**大幅降低**在 S3 留下无法被查询发现的“孤儿文件（Orphaned Files）”的风险（即便在极小概率的“S3 PUT 成功但 `file_list` 提交前进程崩溃”的 **TOCTOU**——检查与使用之间存在时间差——竞态窗口下，重启后仍会对同一对象键执行幂等重传并补齐登记）。
   - **本地小文件预合并与初始全文索引**：如果同分区短时间内产生了多个偏小的本地文件，先在本地预合并并按流配置按需生成初始 Tantivy 全文索引（而面向 256 个文件打包的转置 `.bf` 布隆过滤器则由后台 Compactor 统一构建）。
   - **严格提交顺序**：`PUT 数据文件至对象存储 S3` → `写入 file_list 元数据表` → `删除本地 Parquet 文件`。

### 3. 精妙细节：热数据与冷数据状态切换时的防漏防重

这是很多自研存储引擎极易写挂的隐藏大坑：假设一条日志依次经历“活跃 MemTable → 冻结 Immutable → 本地 Parquet → 上传 S3 并登记进 `file_list`”。如果恰好在状态切换瞬间有一条查询扫进来，如何避免漏读或重读？

OpenObserve 用两招把绝大多数状态切换窗口的竞态条件严密收口：
1. **双源并行查询**：只要查询时间范围覆盖了近期热窗口，Leader 不仅根据 `file_list` 把历史文件分给 Querier，还会同时把查询请求扇出给所有活跃的 Ingester。
2. **基于单调递增 `memtable_id` 的内存快照去重**：每个 MemTable 创建时都被赋予全局单调递增的唯一编号 `memtable_id`（并编码在落盘文件元信息中）。Ingester 响应热查询时，先采集当前仍在活跃 `MemTable` 与 `IMMUTABLES` 中的 `memtable_ids` 集合，扫描本地尚未上传 S3 的 Parquet 文件时直接跳过已被内存读取过的 `memtable_id` 批次；而在本地 Parquet 登记进 `file_list` 之前绝不删除本地文件，确保不漏读（仅在 `file_list` 已提交但本地文件尚未 `unlink` 移除目录项的毫秒级窗口内，理论存在极小概率的双端可见重叠，随后立即收敛）。

---

## 七、小结与下一篇预告

回顾整条写入管线，OpenObserve 用一套高度克制且精密的组合拳化解了对象存储的写入难题：
- **三道无锁/轻量熔断器 + 时间窗/宽表护栏**，守住节点不 OOM、不爆盘、不被脏数据污染的底线；
- **`ProcessedBatch` 并发预处理 + 分桶 `WRITERS` + 单遍流式 Snappy/CRC32 WAL**，把单节点写入吞吐压榨到极致；
- **MemTable → Immutable → 原子 `.tmp` 落盘 → DB 健康检查 → S3 批量上传**，外加 `memtable_id` 跨态去重，同时实现了毫秒级客户端响应、秒级实时可查、崩溃可恢复和 S3 友好大文件。

现在，海量日志、指标和链路数据已经安全地躺进了 S3 的 Parquet/Vortex 文件和 Ingester 的内存里。下一篇，我们走进整个系统最精彩的大脑——**查询引擎**：看看在没有 Elasticsearch 默认全量倒排索引的情况下，OpenObserve 如何用 **Apache DataFusion + 四级剪枝漏斗 + 自研 32 字节转置布隆过滤器 + Tantivy Puffin 提前终止 + Arrow Flight 分布式扇出**，把 TB 级海量数据查询压进几百毫秒：[第 3 篇：用 DataFusion 查海量日志与指标 —— 四级剪枝、32 字节转置布隆过滤器与 Arrow Flight 分布式扇出](./03-datafusion-query-and-pruning.md)。
