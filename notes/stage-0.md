# 阶段 0：看得见的 Kafka

日期：2026-10-10　环境：单节点 KRaft，broker `apache/kafka:4.3.1`，客户端 kafka-clients 4.2.1 / 3.6.2
原始输出：`notes/data/e0-*.txt`

---

## E0.1 段滚动与按时间删除

**假设**：段按 `segment.bytes` 滚动；时间保留按整段删除；活跃段永远不删。

**配置**：`lab-retention` 1 分区，`segment.bytes=1048576`，`retention.ms=60000`；broker 侧 `log.retention.check.interval.ms=30000`（compose 里调小的）。

**操作**：perf-test 写 3500 条 × 1000 B，看目录与 earliest/latest offset，等保留生效。脚本 `experiments/e0-1-retention.sh`。

**观察**：

| 时刻 | 段文件 | earliest / latest |
|---|---|---|
| 写完 | `0`、`1024`、`2048` 三个满段（各 1,037,120 B = 1024 条），`3072` 是活跃段 | 0 / 3500 |
| +82 s | 4 个段**全部**改名 `*.deleted`，新滚出一个空段 `3500` | 3500 / 3500 |
| 再 +56 s | `*.deleted` 文件消失 | — |

- 活跃段的 `.index` / `.timeindex` 是预分配的 10 MB（`segment.index.bytes`），滚动时才截短。
- `segment.bytes=524288` 被拒：`Value must be at least 1048576`。

**结论**：**部分证伪**。

- 「活跃段永远不删」是错的：所有记录都过期时，broker 先滚一个以 LEO 命名的空段，再把旧活跃段一起删掉，分区被清空，log start offset = LEO。
- 删除是两步：先改名 `.deleted`，过 `file.delete.delay.ms`（60 s）再真正删文件。
- 保留粒度是整段，按段内最新一条的时间判断。实际删除时刻 ≈ 段内最新记录 + `retention.ms` + 至多一个检查周期。
- Kafka 4.x 的 `segment.bytes` 下限是 1 MB（KIP-1030）。

---

## E0.2 顺序只在分区内

**假设**：同 key 落同一分区且保序；跨分区无序；无 key 的小流量会被 sticky 分区器全部写进一个分区。

**操作**：控制台生产者写 20 条带 key（k0..k3 轮转），再写 300 条无 key。脚本 `experiments/e0-2-ordering.sh`。

**观察**：

| key | 分区 | 该分区内的值 |
|---|---|---|
| k3 | 1 | seq-3, 7, 11, 15, 19 |
| k0、k1 | 2 | seq-1, 4, 5, 8, 9, … 20（两个 key 交错，但各自保序） |
| k2 | 0 | seq-2, 6, 10, 14, 18 |

- 消费者按分区成块输出，不是发送顺序。
- 300 条无 key 记录：分区 1 +300，分区 0、2 各 +0。

**结论**：**证实**。

- key → 分区是哈希取模，两个 key 可以撞到同一分区。分区内的顺序是写入顺序，跨分区没有任何顺序。
- 无 key 的 300 条小记录一共不到 `batch.size`（16 KB），sticky 分区器根本没有换分区。阶段 1 的 E1.3 量化了这条规则。

---

## E0.3 压缩是每个 batch 的属性

**假设**：同一个 topic、同一个段文件里，不同 codec 的 batch 可以并存。消费者按每个 batch 头里的 `compresscodec` 解码，所以切换 codec 不需要新 topic。

**操作**：`lab-codec` 1 分区，依次用 none / gzip / snappy / lz4 / zstd 各写 400 条（≈1.86 KB 合成航线 JSON），用 `kafka-dump-log.sh` 读段文件里的 batch 头。之后 gzip、zstd 各按 3400 条/s 再写 15 s（"热"阶段）。脚本 `experiments/e0-3-codec.sh`。

**观察**：

冷启动（每个 codec 一个新 JVM，400 条一口气写完）：

| codec | batch 数 | 条/batch | 字节/batch | 字节/条 |
|---|---|---|---|---|
| none | 50 | 8.0 | 15,167 | 1,896 |
| gzip | 50 | 8.0 | 2,924 | 365 |
| zstd | 50 | 8.0 | 2,854 | 357 |
| snappy | 50 | 8.0 | 4,631 | 579 |
| lz4 | 50 | 8.0 | 4,929 | 616 |

热阶段（每个 codec 最后 200 个 batch）：

| codec | 条/batch | 字节/batch | 字节/条 |
|---|---|---|---|
| gzip | 41.9 | 12,416 | 296 |
| zstd | 40.2 | 12,348 | 307 |

- 五种 codec 的 batch 在同一个 `.log` 文件里首尾相接，每行 batch 头都有自己的 `compresscodec:`。

**结论**：**证实**，另有一个意外发现。

- 「codec 是逐批属性，新老可同 topic 共存」在磁盘上直接看到了。
- **意外**：冷启动时所有 codec 都是 8 条/batch，和不压缩一样。原因在源码：判断 batch 满不满用的是**估算的压缩后大小** = 未压缩字节 × 估算压缩率 × 1.05（`MemoryRecordsBuilder.estimatedBytesWritten`）。估算压缩率在每个新 JVM 里从 1.0 开始，每关闭一个 batch 只改善 0.005（`CompressionRatioEstimator`）。冷启动的 400 条在第一个 batch 关闭前就全部追加完了，估算值一次都没更新。
- 热起来以后一个 batch 装 ≈41 条，gzip 每条从 365 B 降到 296 B（−19%）。batch 越大，压缩越好。
- 实际影响：生产者刚启动（每次发版）的头几百个 batch 偏小、压缩比偏差；稳态无影响。
- zstd 默认级别（3）在这份合成数据上比 gzip（6）大 3.7%。方向与此前 Python bench 的「zstd-3 比 gzip-6 差 1.7~3.4%」一致，但这是合成数据，**数值不可引用**。

---

## E0.4 消费组的已提交位点与 LAG

**假设**：LAG = LOG-END-OFFSET − 已提交位点；位点本身是 `__consumer_offsets` 里的一条消息。

**操作**：新组读 50 条后退出，describe，reset 到 earliest（先 `--dry-run` 再 `--execute`），再读 `__consumer_offsets`。脚本 `experiments/e0-4-groups.sh`。

**观察**：

| 分区 | 已提交 | LEO | LAG |
|---|---|---|---|
| 0 | 0 | 5 | 5 |
| 1 | 50 | 305 | 255 |
| 2 | 0 | 10 | 10 |

- reset 之后三个分区的已提交位点都是 0。
- `__consumer_offsets`：50 个分区，`cleanup.policy=compact`。每次提交每个分区写一条记录，key 是 `(group, topic, partition)`，value 里有 `offset`、`commitTimestamp`，4.x 还多了 `topicId`。
- 4.3 的控制台消费者启动时打印：`The consumer rebalance protocol (KIP-848) is production-ready! Set group.protocol=consumer to try it out.`

**结论**：**证实**。

- 50 条全部来自分区 1（第一次 fetch 只拿到了它的数据），提交的正好是打印出来的 50 条，不是 poll 回来的全部。
- 普通 `KafkaConsumer` 开着 `enable.auto.commit` 时提交的是 poll 之后的 position，可能多于实际处理的条数。这一点留到 E2 / E4.1 用自己的消费者验证。
- 「改位点要求组内无活跃成员」：reset 在消费者退出后才执行成功。
- 位点就是 compact topic 里的一条消息。监控上常见的积压锯齿，在这里就是 Flink 每 180 s（checkpoint 间隔）写一次这条消息。

---

## 顺带学到的工具差异（4.3）

- KIP-1147 改了 CLI 参数名：`--command-property`（替代 `--producer-property` / `--consumer-property`）、`--reader-property`、`--formatter-property`（替代 `--property`）。旧名字还能用，`--help` 标记为 DEPRECATED。
- `OffsetsMessageFormatter` 在 `org.apache.kafka.tools.consumer` 包下。4.3 输出的 JSON 记录之间没有换行，需要自己切分。
