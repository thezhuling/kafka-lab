# 阶段 1：生产者内部

日期：2026-10-10　环境：单节点 KRaft（broker 4.3.1），客户端 kafka-clients 4.2.1；标注 3.6.2 的是 `LAB_PROFILE=prod-fidelity`
载荷：≈1.86 KB 合成航线 JSON；默认速率 3400 条/s ≈ 6.3 MB/s（模拟一个繁忙的单实例）
原始输出：`notes/data/e1-*.txt|log|csv`

本阶段对几条常见生产经验的验证，汇总在文末「实践要点」。

---

## E1.1 linger.ms：同步发送 vs 异步发送

**假设**：同步 `send().get()` 每条都要独自等满 linger（例如 4 s/条 = 2 次串行同步发送 × 2 s）；异步发送时 linger 摊到整个 batch。

**操作**：`experiments/e1-1-linger.sh`。

**观察 1：客户端默认值不同**（来自启动日志 `ProducerConfig values`）

| 配置 | 4.2.1 | 3.6.2 |
|---|---|---|
| `linger.ms` | **5** | **0** |
| `batch.size` | 16384 | 16384 |
| `acks` | -1（all） | -1（all） |
| `enable.idempotence` | true | true |

**观察 2：同步发送**

| linger.ms | 条数 | send→ack 平均 |
|---|---|---|
| 0 | 400 | 1.4 ms |
| 5 | 400 | 9.0 ms |
| 50 | 40 | 61.4 ms |
| 2000 | 5 | 2044.5 ms |

**观察 3：异步发送，看每个 batch 实际等了多久（`record-queue-time-avg`）**

| 场景 | linger 0 | linger 5 | linger 50 | linger 2000 |
|---|---|---|---|---|
| 3400/s，batch.size 16 KB | 0.0 ms / 2 KB | 1.3 ms / 9 KB | 1.4 ms / 9 KB | 1.4 ms / 9 KB |
| 3400/s，batch.size 1 MB | — | 5.4 ms / 37 KB | 49.1 ms / 323 KB | 152 ms / 984 KB |
| 200/s，batch.size 16 KB | — | 6.4 ms / 4 KB | 21.3 ms / 9 KB | 21.0 ms / 9 KB |

（格式：排队时间 / 平均 batch 大小）

**结论**：**证实**，并修正一个直觉。

- 同步发送每条都付满 linger。「2 次同步发送 × linger 2 s = 4 s/条」在实验室复现：linger 2000 时单次同步发送 2045 ms。
- 异步时 linger 只是**上限**。batch 实际等待 = min(linger, 填满 batch.size 的时间, 同一 broker 上任一 batch 就绪的时间)。最后一项来自源码 `RecordAccumulator.drainBatchesForOneNode`：只要某个节点有一个 batch 就绪，sender 会把这个节点上**每个分区的第一个 batch** 一起取走，满不满都取。所以 16 KB 时 linger 从 5 调到 2000，结果一模一样。
- **升级陷阱**：3.6.2 → 4.x 时 `linger.ms` 默认值从 0 变成 5（KIP-1030）。没显式配 linger 的同步发送，每条会慢 5–8 ms（实测 1.4 → 9.0 ms）。
- **日志陷阱**：配置打印用的 logger 换了。3.6.2 用 `ProducerConfig`，4.2.1 用 `AbstractConfig`。生产日志配置如果按 logger 名静音过其中一个，升级或降级后这份配置打印会消失或冒出来。
- 每次运行的**第一次 `send()` 都阻塞 150–190 ms**，这是在拉元数据（受 `max.block.ms` 管）。

---

## E1.2 BufferPool 槽位

**假设**（此前的结论）：`buffer.memory=128 MB`、`batch.size=64 MB` ⇒ 只有 2 个槽位。broker 应答一慢于 linger，第三个 batch 就拿不到内存，`send()` 阻塞调用线程，最长 `max.block.ms`。改成 256 KB 有 512 个槽位，不会阻塞。

**配置**：3400 条/s，`linger.ms=50`，`buffer.memory=128 MB`，40 s。从第 8 s 到第 28 s，用 `tc netem` 在 broker 网卡出方向加 200 ms 延迟（sidecar 容器加入 broker 的网络命名空间）。topic `lab-bigbatch` 允许 ~95 MB 的 batch，避免混入 E1.2b 的失败。脚本 `experiments/e1-2-bufferpool.sh`。

**观察**（每行 2 s；延迟窗口约在 8–28 s）：

| | 64 MB，max.block 10 s | 256 KB，max.block 10 s | 64 MB，max.block 100 ms |
|---|---|---|---|
| 延迟开始后多久阻塞 | 同一个 2 s 窗口内（`waiting-threads=1`，可用内存 0） | 不阻塞 | 同一个 2 s 窗口内 |
| 一条都没发出去的 2 s 窗口 | 4 个（10、12、26、28 s） | 0 | 实际是每 2 s 只发出 ~20 条 |
| `send()` 最长阻塞 | 5,796 ms（另一次 6,751 ms） | 154 ms（只有启动那次） | 115 ms（每次都卡在 max.block） |
| 窗口末的可用内存 | 0 | 7.0 MB（从 124.5 MB 一路降） | 0 |
| 最大 batch | 28 MB | 255 KB | 37 MB |
| ack p99 | 16.8 s | 20.3 s | 16.5 s |
| 失败 | 0 | 0 | `BufferExhaustedException` 127，另见下 |

两个对照实验：

- 256 KB 加 `send.buffer.bytes=4 MB`，结果与 256 KB 完全相同。
- 64 MB、max.block 100 ms 跑了两次：第一次失败 123（`BufferExhausted`）+ 1；第二次另有 **22,498 条 `UnknownServerException`**。broker 日志显示它在追加一个 42 MB 的 batch 时 `OutOfMemoryError: Cannot reserve 42541542 bytes of direct buffer memory`（直接内存上限 = 512 MB 堆），然后整批失败。

**结论**：**证实**，附三条修正。

- 2 槽位机制完全如预期：慢下来的那一刻，业务线程就被卡在 `send()` 里，一卡就是秒级。超过 `max.block.ms` 的记录**不是抛异常**，而是经回调拿到 `BufferExhaustedException`。只要丢弃 Future 又不挂回调，这些丢失就完全看不见。
- 256 KB 不是免疫，只是把阻塞推迟了：内存在 20 s 里从 124.5 MB 降到 7 MB。按生产速率，128 MB 大约能顶 20 s 的 broker 变慢，之后一样会阻塞。区别在于 64 MB 是「一慢就卡」，256 KB 是「慢 20 s 才卡」。
- **我的一个假设被证伪**：延迟期间吞吐跌到约 0.6 MB/s。我原以为是客户端 128 KB 的 `send.buffer.bytes` ÷ 200 ms RTT，但加大到 4 MB 毫无变化。瓶颈在客户端调不到的地方，很可能是 Docker Desktop 的端口转发那一跳。所以这里注入的是「严重变慢」，比单纯 RTT > linger 更狠。
- 64 MB 在变慢期间让 batch 长到 28–42 MB。broker 也扛不住：实验室 broker 只有 512 MB 堆，被一个 42 MB 的 batch 打出直接内存 OOM，整批 2.2 万条失败。这是我为了隔离把 topic 上限调到 95 MB 造成的，生产不会这样配。但它说明：**batch.size 远大于 broker 消息上限，不存在安全的结局**，见 E1.2b。

---

## E1.2b batch.size 大于 broker 消息上限（新发现）

**来由**：E1.2 第一版用 `docker pause` 冻结 broker，topic 是默认 1 MB 上限的 `lab-producer`。64 MB 的几次运行在冻结**之前**就已经卡死：10 s 时 34,004 条只 ack 了 203 条。那一版的原始输出保留在 `notes/data/e1-2-v1-*`。

**机制**：`batch.size` 只是 batch 的生长上限。正常时 linger 50 ms 会在 ~315 KB 时关掉 batch。但只要 sender 一时取不走（启动时拉元数据、GC、broker 变慢），打开的 batch 就一直吸收新记录。64 MB 时没有任何东西拦住它超过 broker 的 `message.max.bytes`（默认 1 MB）。broker 回 `MESSAGE_TOO_LARGE`，客户端拆分后重试。

**操作**：无任何故障注入，唯一的停顿是生产者自己启动时 ~180 ms 的元数据等待（固定速率调度随后补发一小波）。30 s，3400 条/s，linger 50。脚本 `experiments/e1-2b-too-large.sh`。

**观察**：

| 客户端 | 幂等 | 发生了什么 | 丢失（TimeoutException） | 耗时 |
|---|---|---|---|---|
| 4.2.1 | 开 | 拆分 2 次，之后该分区 125 次 `OUT_OF_ORDER_SEQUENCE_NUMBER` 重试 | **36,291 条（36%）** | 121 s |
| 4.2.1 | 关 | 拆分 2 次，成功 | 0 | 30 s |
| **3.6.2** | 开 | **2,164 次「拆分并重试」死循环** | **715 条** | 120 s |
| **3.6.2** | 关 | 2,159 次死循环 | 717 条 | 120 s |
| 4.2.1，256 KB | 开 | 无告警 | 0 | 30 s |

> **11-05 更正**：上表每行只跑了一次，715 条和 36% 都不能当稳定结论。重复运行（64 MB、幂等开，含 10 月那次；数据在 `notes/data/e1-2b-guided-*`）：
>
> | 客户端 | 失败条数 |
> |---|---|
> | 4.2.1 | 36291、0、36545、36648、36708、36441 |
> | 3.6.2 | 715、37204、848、37915、37437、764 |
>
> - 4.2.1 丢得多时约等于一个 64 MB 箱子：分区卡住后，粘性分区继续写满 `batch.size` 才换。这是绝对量，「36%」只是 30 秒运行的比例。
> - 3.6.2 约 3.7 万条的 3 次，每次都有 2 个 `OUT_OF_ORDER_SEQUENCE_NUMBER`，且 `send()` 卡满 10 s（2 槽位全满），整个生产者停到 120 s 过期；轻的 3 次（含只记了失败数的 10 月那次）丢的是超限箱子本身。两种结局的成因没有查到底。

源码对照（`RecordAccumulator.splitAndReenqueue`）：

- **3.6.2**：`bigBatch.split(this.batchSize)`，按 `batch.size` 拆。64 MB 时拆出来还是那个超大 batch，于是被拒、再拆、再被拒，直到 `delivery.timeout.ms`（120 s）后整批失败。
- **4.2.1**：已经拆过的 batch 再拆时，目标是 `max(最大单条, 当前大小 / 2)`，所以拆分会收敛。但开着幂等时，拆完后这个分区陷入序列号错误循环（原因未深究，作为观察记录）。

**结论**：这是 64 MB 配置的**第三个风险**，比槽位阻塞更隐蔽：

- 不需要 broker 故障，任何 >160 ms 的停顿（1 MB ÷ 6.3 MB/s）都会造出一个超限 batch。
- 在 3.6.2 客户端上，这个 batch 里的记录会在 120 s 后经回调失败。业务侧丢弃了 Future，所以没有任何感知。
- 能不能在生产触发，取决于三件事，见文末自查清单。尤其是压缩：broker 检查的是**压缩后**的 batch 大小。zstd 约 1/6 的压缩比下，阈值相当于 ~6 MB 未压缩数据，需要更长的停顿才会触发。

---

## E1.3 sticky 分区器在一个分区上停多久

**假设**：key 为 null 时，内置分区器（KIP-794）按**累计字节**换分区，与条数无关。源码细节（`BuiltInPartitioner.updatePartitionInfo`）：累计 ≥ `batch.size` **且**该分区队列里的 batch 都已满时才换；否则继续等，硬上限 2 × `batch.size`。由此预测：

- 靠 linger 发走的 batch：每次 drain 后队列瞬间为空，第一次 drain 就换，≈ 1 × batch.size；
- 追加快于发送：队尾永远有个没满的 batch，只能等到 2 × 上限。

**操作**：`experiments/e1-3-sticky.sh`，12 分区，linger 50，按 ack 回调记录每条落在哪个分区，统计「连续落在同一分区」的段长。

**观察**：

| 场景 | 每段条数（中位 / 平均） | 每段字节 | 相对 batch.size |
|---|---|---|---|
| 6.3 MB/s，16 KB，1.8 KB/条 | 9 / 10.0 | 18.3 KB | 1.1× |
| 6.3 MB/s，256 KB，1.8 KB/条 | 140 / 149 | 274 KB | 1.07× |
| 6.3 MB/s，256 KB，**18 KB/条** | 15 / 17.1 | 300 KB | 1.17× |
| 6.3 MB/s，1 MB | 702 / 729 | 1,339 KB | 1.3× |
| 6.3 MB/s，**64 MB**，75 s | 35,578 / 42,705 | 每段 ≈65 MB 或 ≈130 MB | **1× 或 2×** |
| 不限速，16 KB | 16 / 17.8 | 32.6 KB | 2.0× |
| 不限速，256 KB | 276 / 300 | 551 KB | 2.1× |

64 MB 那次 75 s 里只碰到 12 个分区中的 6 个：`{0=35526, 2=5898, 4=71266, 5=35516, 7=35578, 10=71218}`。

**结论**：**证实**，附一条修正。

- 记录大 10 倍，每段条数少 10 倍，每段字节不变。换分区只看字节。
- 线性规则要改成「1–2 × batch.size」：64 MB 在 6.3 MB/s 下每个分区停 **10 s 或 21 s**，两种都出现了。此前估算的「0.98~6.08 MB/s ⇒ 10~65 秒」应改为 **10~130 秒**。
- 64 MB 时 75 s 只用到一半分区，倾斜是结构性的，不是采样假象。256 KB 时每段 ≈ 270 KB，约 42 ms 换一次分区，原结论成立。

**引导版复跑（11-09，`experiments/guided/e1-3-sticky.sh`，10 分区，日志 `notes/data/e1-3-guided-*.log`）**：

| 运行 | 每段中位 | 相对 batch.size | 平均 batch（指标 `batch`） | 分区 |
|---|---|---|---|---|
| 256 KB，1880 B/条，6.3 MB/s | 140 | 1.0× | 149 KB（满箱 ≈ 261 KB） | 10 个，最多/最少 1.6 倍 |
| 16 KB | 9 | 1.0× | 9.8 KB（满箱 ≈ 15 KB） | 10 个 |
| 256 KB，18 KB/条 | 15 | 1.03× | 145 KB | 10 个 |
| 64 MB，60 s | 35 556 | 1.0× | 341 KB（linger 发走） | **3 个**：`{0=71210, 1=106777, 9=26015}` |
| 256 KB，不限速 | 276 = 2 × 138 | 2.1× | 261 KB（全满） | 10 个，各分区条数几乎都是 276 的整数倍 |

两条修正和补充：

- **1 倍和 2 倍的分界是 sender 有没有空，不是 batch 装满要多久**。6.3 MB/s 时平均 batch 约为满箱的一半：每段是「1 个满箱 + 1 个只有 1–2 条的小箱」（140 = 138 + 2，9 = 8 + 1，15 = 14 + 1）。越过门槛的那条开了新 batch，它很快被 drain 走，队列一空，下一次 append 前的 `partitionChanged` 检查就换分区。不限速时 sender 跟不上，新 batch 留在队尾装到满才换，正好 2 满箱。新 batch 为什么只有 1–2 条就被取走，源码路径还没对上（drain 每次只取每个分区的队首）；可开 `producer.internals` TRACE 看 `Completed previously disabled switch` 验证。
- **64 MB 的「2×」来自随机又选到同一分区，不是 2 × batch.size 规则**。64 MB 时 batch 都是 linger 发走的，计数器到 64 MB 后最多再等一个 linger 就换，单段只能是 ≈ 1×。71 248 条那段 = 2 × 35 6xx，是 `nextPartition` 随机选回了同一分区（概率 1/分区数），两段被连续统计成一段。所以上面「10 s 或 21 s」的现象成立，但原因要改：**单段 = 64 MB ÷ 速率（6.3 MB/s 时约 10 s），偶尔连续选中同一分区而翻倍、三倍**。此前的「0.98~6.08 MB/s ⇒ 10~65 秒」作为单段停留是对的，「10~130 秒」的修正应撤回，改为「单段 10~65 秒，可能连续命中而成倍」。


---

## E1.6 大记录：比 batch.size 大、比上限大

**假设**（设计稿）：记录 > `batch.size` 走非池化缓冲、自成一批；超过 `max.request.size` 在 `send()` 同步阶段抛 `RecordTooLargeException`。

**操作**：`experiments/guided/e1-6-large-records.sh`，每组一个 1 分区 topic，不带 key。A 组 `linger.ms=1000`；B 组 2,000,000 字节 × 5 条。4.2.1 每组 3 轮（`notes/data/e1-6-guided-rehearsal.txt`），引导版正式运行日志 `notes/data/e1-6-guided-*.log`；too-big、client-raised 另在 3.6.2 跑过。

**观察**：

| 运行 | 配置 | 每箱 | 平均 send→ack | 结果 |
|---|---|---|---|---|
| small | 256 KB，1.8 KB，20/s | 20~21 条 | 517 ms | linger 发走 |
| packed | 256 KB，95 KB，20/s | 2 条（3 × 95079 > 262144） | 80 ms | 第 3 条放不下才发 |
| alone | 16 KB，95 KB，20/s | 1 条 | 55 ms | 等下一条（间隔 50 ms） |
| alone-slow | 16 KB，95 KB，2/s | 1 条 | 485 ms | 等下一条（间隔 500 ms） |
| too-big | 默认 | — | — | 回调 5、抛出 0；原文 `… max.request.size configuration` |
| client-raised | max.request.size 5 MB | — | — | 回调 5、抛出 0；原文 `… the server will accept`；无 WARN、无拆分 |
| both-raised | 两边 5 MB | 1 条，约 2,000,045 B | 110 ms | 成功 |
| zstd-default | zstd，默认 | — | — | 按压缩前 2000062 B 被客户端拒 |
| zstd | zstd，客户端 5 MB | 1 条，约 229,000 B | 151 ms | broker 按压缩后收下 |

**结论**：

- **推翻**「`send()` 同步阶段抛」：`ensureValidRecordSize` 抛出的 `ApiException` 在 `doSend` 里被接住，当场调用回调并返回 `FutureFailure`。4.2.1 和 3.6.2 都是「回调失败 5、抛出 0」。
- **修正**「自成一批」：是自成一批，但不算满。源码推断：缓冲区按 `max(batch.size, estimateSizeInBytesUpperBound)` 分配，`MemoryRecordsBuilder.isFull()` 要求写入 ≥ 容量，上界比实际多几个字节，所以不成立；要等下一条 `tryAppend` 失败（deque > 1）或 linger。
- 客户端 `max.request.size` 看压缩前单条；broker `max.message.bytes` 看压缩后整批。
- 未测：非池化缓冲、大记录压缩比、消费端 `max.partition.fetch.bytes` 对 > 1 MB 记录的影响。
## E1.4 压缩：整箱压、batch.size 比估算值、CPU 在哪

**假设**（设计稿）：`compression-rate-avg` 随 codec/level 变；压缩 CPU 只看 `kafka-producer-network-thread`；与此前的 Python bench 交叉验证。

**操作**：`experiments/guided/e1-4-compression.sh`，13 个运行，每个一个 1 分区 topic，不带 key，合成航线 JSON 约 1880 B/条。4.2.1 为主，`-old` 用 3.6.2。预演 3 轮（`notes/data/e1-4-guided-rehearsal.txt`，caffeinate 下），引导版正式运行日志 `notes/data/e1-4-guided-*.log`、汇总 `e1-4-guided-run.txt`（11-10）。压缩比 = 条数 × 1880 ÷ 磁盘字节。

**观察**：

| 运行 | 配置 | 每箱条数（中位） | 压缩比 | CPU send() 调用 / 发送（ms） |
|---|---|---|---|---|
| a-l0 | zstd，1 MB，200/s，linger 0 | 1 | 2.8 | — |
| a-l50 | 同上，linger 50 | 11 | 5.5 | — |
| a-l1000 | 同上，linger 1000 | 201 | 6.3 | — |
| b-none | none，16 KB，2000/s | 8 | 1.0 | — |
| b-zstd | zstd，16 KB，2000/s | 8 → 35~46 锯齿 | 6.1 | — |
| b-zstd-old | 同上，3.6.2 | 8 → 35~46 锯齿 | 6.1 | — |
| c-none | none，1 MB，2000/s，linger 100，4 万条 | 204 | 1.0 | 715 / 462 |
| c-gzip | gzip | 204 | 6.7 | 2896 / 504 |
| c-zstd-1 | zstd level 1 | 204 | 6.1 | 1026 / 496 |
| c-zstd-3 | zstd level 3 | 204 | 6.4 | 1140 / 551 |
| c-zstd-9 | zstd level 9 | 204 | 7.3 | 2092 / 915 |
| c-old-zstd-9 | 3.6.2，`--raw=compression.zstd.level=9` | 203 | 6.4 | 1005 / 457 |
| d-recompress | 生产者 zstd，topic `compression.type=gzip` | 201 | 6.7，磁盘 gzip ×20 | — |

**结论**：

- 压缩比随每箱条数涨，但有上限：每多一条约 +300 B（1→11 条 306，11→201 条 295），首条多约 380 B；上限 ≈ 1880 ÷ 300 ≈ 6.3。
- 开压缩后 `batch.size` 比的是估算的压缩后大小（`uncompressed × estimate × 1.05`）。`CompressionRatioEstimator` 按 topic+codec 记估计值，从 1.0 起，变好每箱 −0.005，变差至少 +0.05。实测开头 8 条，约 160 箱后到 46，之后 35~46 锯齿（46→35 对应估计值 0.18→0.236）；磁盘每箱中位约 11400 B、最大 14195 B，装不满 16384。3.6.2 相同。启动积压的箱子在创建时估计值都还是 1.0，全是 8 条。
- **推翻**「只看 network-thread」：压缩 CPU 主要在 send() 调用线程。减去 c-none 后两线程合计：zstd-1 345、zstd-3 514、zstd-9 1830、gzip 2223 ms。zstd-9 时发送线程也 +453 ms，三轮稳定，原因未查实。
- zstd level 9 比 3：压缩比 +14%，压缩 CPU 约 3.5×。level 1 与 3 的 CPU 在噪声内。
- 3.6.2 传 `compression.zstd.level`：被忽略（比值 6.4 = level 3），无 WARN，只有 INFO `These configurations '[compression.zstd.level]' were supplied but are not used yet.`
- topic `compression.type=gzip` 时 broker 把 zstd 批重压成 gzip（比值与 c-gzip 相同）。
- 未测：broker 重压的 CPU、消费端解压 CPU、真实报文的比值。此前的 bench 也是合成数据，「交叉验证生产比值」做不了。单次线程 CPU 波动几百 ms，只取倍数级结论。
- 坑：payload 池 4096 条循环，每箱要远少于 4096，否则重复消息抬高比值。Mac 睡眠会让 Docker 时钟漂移，出 `TimeoutException`/`InvalidTimestampException`，预演要 `caffeinate -is`。

## E1.7 幂等与顺序：重发造成重复和乱序，幂等都挡得住

**假设**（设计稿）：关幂等时注入重试可见重复与乱序；开幂等时（PID + sequence）不重复、分区内顺序保持。

**操作**：`experiments/guided/e1-7-idempotence.sh`，4.2.1 为主（C 组也跑 3.6.2），1 分区，不带 key，约 385 B/条，消息头 `seq` 带发送编号，`bin/lab check` 读回数重复 / 乱序（编号第一次出现时前面已有更大的）/ 缺。B、D：单节点，`netem` 让 broker 回包晚 400 ms（2 s / 3 s），`request.timeout.ms=300`，D 另设 `delivery.timeout.ms=1000`。E：3 节点停 kafka-3（ISR 1,2），`bin/lab flip` 约每 0.2 s 把 topic `min.insync.replicas` 在 3/2 间切，2000/s × 20 s，`linger.ms=0`。预演 3 轮（`notes/data/e1-7-guided-rehearsal.txt`，11-10），正式运行日志 `notes/data/e1-7-guided-*.log`、E 组磁盘顺序 `e1-7-guided-e-order.txt`（11-19）。

**观察**（11-19 正式；方向与预演 3 轮一致）：

| 运行 | 配置 | 回调失败 | 重复 | 乱序 | 缺 | 重试 WARN |
|---|---|---|---|---|---|---|
| a-off / a-on | 两进程先后各 30 条 | — | — | — | — | dump-log：off 全是 PID -1 / seq -1；on PID 17000、17001，seq 各从 0 起 |
| b-off / b-on | 回包晚 400 ms × 2 s | 0 / 0 | 30 / 0 | 0 / 0 | 0 / 0 | 各 5 × REQUEST_TIMED_OUT |
| d-off / d-on | 同上 × 3 s，delivery 1 s | 322 / 315 | 0 / 0 | 0 / 0 | 295 / 286 | 各 5 × REQUEST_TIMED_OUT |
| e-off5 | 关幂等，in-flight 5 | 0 | 408 | 259 | 0 | 86 × NOT_ENOUGH_REPLICAS、55 × REQUEST_TIMED_OUT |
| e-off1 | 关幂等，in-flight 1 | 0 | 58 | 0 | 0 | 41 × NOT_ENOUGH_REPLICAS、6 × REQUEST_TIMED_OUT |
| e-on | 开幂等，in-flight 5 | 0 | 0 | 0 | 0 | 50 × NOT_ENOUGH_REPLICAS、41 × REQUEST_TIMED_OUT，无 OUT_OF_ORDER_SEQUENCE_NUMBER |

C 组（4.2.1 / 3.6.2）：只写 `acks=1` → 关 / 关，INFO `Idempotence will be disabled because acks is set to 1`；`acks=1` + `enable.idempotence=true` → ConfigException / ConfigException；只写 `retries=0` → 关 / 关，INFO；只写 in-flight 6 → ConfigException / 关 + WARN（「in v4.0.0 and onward, this will become an error」）。被关时 `ProducerConfig values` 显示 `enable.idempotence = false`。

**结论**：

- 关幂等时 PID / baseSequence 都是 -1；开幂等每次启动拿新 PID，sequence 按 PID + 分区从 0 起。
- broker 对号：下一号写；最近 5 个 batch 里有的不写、回成功带原 offset；跳号回 OUT_OF_ORDER_SEQUENCE_NUMBER（客户端可重试，`TransactionManager.canRetry`）。
- 回执超时：客户端断开连接，in-flight 全部按最早先作废（`NetworkClient.cancelInFlightRequests` 用 `descendingIterator`），每个都是 REQUEST_TIMED_OUT。e-off5 的 55 行超时 WARN = 11 簇 × 5，e-off1 = 6 簇 × 1。实测超时时 in-flight 的几箱**都已写入**（seq 5677～5691 顺写一遍后 5684～88、5681～83、5677～80 再写一遍），所以这条路只造成重复。
- 被退回：关幂等时 `RecordAccumulator.reenqueue` 用 `addFirst`，按最早先塞回 → **整箱倒序重发、箱内不动**（10228 后为 10233～37、10230～32、10229）→ 乱序。开幂等时 `insertInSequenceOrder`，加上 broker 跳号拒收，0 乱序。
- **推翻**预测讲评里的两种说法：「1 号被退、2 号被收下造成乱序」（e-on 三轮 + 正式都无 OUT_OF_ORDER，这种情况很少）；「超时时只有第一箱写了」（实测几箱都写了）。11-20 更正：被推翻的只是这个推论，不是「broker 同一连接串行处理」本身；E1.5 原型里慢副本 30 ms 时 in-flight 1 和 5 吞吐几乎一样（1192 对 1278 条/秒），支持串行。
- in-flight 1 只治乱序，不治重复。回调每条恰好一次，过期时失败 ≥ 缺；失败后业务补发拿新 sequence，幂等认不出。
- `ProducerConfig values` 清单也是 INFO（`AbstractConfig.logAll` 用 `log.info`），日志只收 WARN 时看不到幂等被关。
- 未测 / 未查：`record-retry-*` 指标；`min.insync.replicas` 切到 3 时已写入请求为何卡到超时（broker 源码没查）；3.6.2 明写幂等 + in-flight 6 报错只来自源码；A/B/D/E 只跑了 4.2.1；多分区、事务、UNKNOWN_PRODUCER_ID。
- 环境：bootcamp 的 kafka-docker-env worktree 已删，切 3 节点直接 `docker stop/start` 容器。

## E1.5 acks：平时的代价，和一个慢副本拖慢了谁

**假设**（设计稿原写法）：停 ISR 让 `acks=all` 失败、`acks=1` 静默成功后可丢。11-20 用户把范围改成 A 正常代价 + B 慢副本 300 ms + D 慢副本 30 ms，不做 C 杀 leader。

**操作**：`experiments/guided/e1-5-acks.sh`（10 个运行），4.2.1，3 节点，topic 1 分区 RF=3 `--replica-assignment 1:2:3`（leader kafka-1 = 主控制器），`min.insync.replicas=2`。`netem` 只加在 kafka-3 出向（它的 fetch 晚到）。2000/s × 约 400 B，`linger.ms=5`，`batch.size` 16 KB（约 41 条），in-flight 5，`delivery.timeout.ms` 120 s，`buffer.memory` 32 MB；`acks=0/1` 关幂等。原型 `notes/data/e1-5-prototype.txt`，预演 3 轮 `e1-5-guided-rehearsal.txt`，正式运行（11-20 16:44–16:53）`e1-5-guided-*.log` 与摘要 `e1-5-guided-run.txt`（含 kafka-1 的 ISR 日志）。

**观察**（11-20 正式；除 b-all-256k 外与预演 3 轮一致）：

| 运行 | 确认 / 发送 | p50 | request-latency | in-flight | 每请求条数 | queue-time | 每秒确认 | ISR |
|---|---|---|---|---|---|---|---|---|
| a-0 / a-1 / a-all | 全部 | 3.3 / 4.6 / 6.1 ms | 0.0 / 1.6 / 4.4 ms | 0 / 0 / 2 | 约 12.5 | 6 ms | 约 1970 | 不变 |
| b-1（300 ms，60 s） | 120001 / 120001 | 4.6 ms | 1.6 ms | 0 | 11.9 | 6 ms | 1993 | 第 42 s 移出 3 |
| b-all（300 ms） | 17266 / 40001，失败 22735 × TimeoutException | 62.9 s | 1512 ms | 5 | 41.0 | 92 s | 139（确认期间） | 不变 |
| b-all-256k | 40001 / 40001 | 33.6 s | 5804 ms | 4 | 606 | 24 s | 约 530（预演 702） | 不变 |
| d-1（30 ms） | 全部 | 4.6 ms | 1.5 ms | 0 | 12.3 | 6 ms | 1980 | 不变 |
| d-all | 全部，31 s 确认完 | 5.8 s | 156 ms | 5 | 40.9 | 5.2 s | 1312 | 不变 |
| d-all-inf1 | 全部，33 s | 6.8 s | 33 ms | 1 | 41.0 | 5.9 s | 1230 | 不变 |
| d-all-256k | 全部 | 180 ms | 157 ms | 5 | 62.8 | 31 ms | 1961 | 不变 |

**结论**：

- 平时 `acks=all` 只多一轮复制（约 1 ms），吞吐不变；`acks=0` 的 request-latency 和 in-flight 都是 0。
- ISR 判的是「追平」不是「快慢」：`acks=all` 时 leader 只能以慢副本的速度收数据，它一直追平，ISR 不变、UnderReplicated 不会报（只看了 ISR，没看指标）。`acks=1` 时 kafka-3 的 `lastCaughtUpTimeMs` 停在开始后约 1 s（每秒只复制约 410 条），第 42 s 才 Shrinking ISR（30 s + 推测 15 s 一次的检查，源码没核对）；移出时 HW 16884、LEO 82584，**移出前 HW 被慢副本拖住，消费者读不到**。
- 慢副本时 broker 同连接串行：request-latency ≈ in-flight × 一轮（1.51 s ≈ 5 × 0.3；156 ms ≈ 5 × 31；in-flight 1 时 33 ms），吞吐 ≈ 每请求条数 ÷ 一轮（41 ÷ 0.3 ≈ 137，实测 139；41 ÷ 0.032 ≈ 1280，实测 1312），in-flight 1 和 5 只差约 7%。
- 进 > 出就在生产者内存积压：b-all queue-time 第 5 s 已 1.8 s、最后 92 s，`buffer-available-bytes` 20 s 内 33.5 → 18.7 MB；request-latency 卡在 1.5 s 不涨；第一个回调失败在第 125–130 s（第 8.8 s 后发的全部过期），之后 10 s 成片失败。
- `batch.size` 是杠杆：d-all-256k 每请求 ≈ 2000 × 0.032 ≈ 63 条，不积压，p50 ≈ 5 轮 + 半轮 ≈ 180 ms。慢 300 ms 时不成立：b-all-256k 每请求约 240 KB 要约 4 个来回（5.8 s ÷ 5 ≈ 1.16 s）。推测是 follower `replica.socket.receive.buffer.bytes` 默认 64 KB 限制了 BDP（64 KB ÷ 0.3 s ≈ 210 KB/s，与 b-all-256k 约 530 条/秒、b-1 kafka-3 约 410 条/秒同量级）。**未验证**（11-20 用户决定不做；验证法：调大 kafka-3 该参数重跑 b-all-256k、b-1）。
- 未测：C 组杀 leader（`acks=1` 丢已确认数据）、`acks=0` offset -1、in-flight 10、UnderReplicatedPartitions 指标本身、缓冲区满后 `send()` 阻塞；b-all-256k 单次与预演差得多，只看方向；a-all 本次 p99 123 ms（预演 20～74 ms）。

---

## 实践要点：常见结论的验证与自查清单

| 常见结论 | 实验室结果 | 状态 |
|---|---|---|
| `batch.size=64 MB`、`buffer.memory=128 MB` ⇒ 2 槽位 ⇒ broker 一变慢就阻塞业务线程、静默丢数 | 机制复现。阻塞在变慢后的同一个 2 s 窗口内开始，单次 `send()` 阻塞 5.8–6.8 s；超时记录经回调失败，不抛异常 | ✅ 证实 |
| 改 256 KB 就不阻塞 | 能顶住 ~20 s 的严重变慢（128 MB ÷ 6.3 MB/s），之后一样阻塞 | ⚠️ 补充上限 |
| 64 MB 分区驻留 10~65 s | 单段 ≈ 1 × batch.size（linger 发走的 batch），6.3 MB/s 时约 10 s；观察到的 21 s 是随机连续选中同一分区（11-09 复跑更正，原写「1–2 ×、10~130 s」） | ✅ 证实（附连续命中） |
| 「批生命周期 = linger + RTT」 | 只在 batch 填不满且同 broker 无其他就绪 batch 时成立；64 MB 时确实成立 | ⚠️ 补充条件 |
| （新）batch.size 大于 broker 消息上限 | 3.6.2：拆分死循环 120 s 后整批失败；4.2.1 + 幂等：序列号卡死丢 36% | 🆕 新风险 |
| 2 次同步发送 × linger 2 s = 4 s/条 | 单次同步发送 linger 2000 → 2045 ms | ✅ 证实 |
| （新）一个慢而没挂的副本 | `acks=all` 被拖到排队几十秒、约 2 分钟后成片过期，ISR 不变、副本不足告警不响；`acks=1` 生产者无感但移出前 HW 卡住拖消费者（E1.5） | 🆕 新风险，生产者要监控 queue-time 与 buffer-available-bytes |

**自查清单**（判断 E1.2b 会不会在你的环境触发）：

1. broker `message.max.bytes` 和 topic 的 `max.message.bytes` 实际值。
2. 生产者启动日志里 `ProducerConfig values` 的 `batch.size`、`linger.ms`、`compression.type`、`enable.idempotence`、`acks`，以日志为准，不以代码为准。这份清单和 `Idempotence will be disabled` 都是 INFO（E1.7）；配置里有 `acks=1` / `retries=0` / in-flight > 5 又没明写 `enable.idempotence` 时，幂等已被悄悄关掉。
3. 生产者日志里有没有 `MESSAGE_TOO_LARGE` 或 `splitting and retrying`。有的话，就是这条路径在丢数。
