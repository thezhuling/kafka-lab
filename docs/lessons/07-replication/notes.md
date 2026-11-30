# 第 7 课：副本：3 台 broker 挂一台会怎样

**状态**：10-14 备课，10-29 预测、实践与讲评，10-29 至 10-30 理解检查 3 轮（第 4 轮在 `exams/lesson-7-quiz-round4.md`）。

**一句话**：每个分区存 N 份，一份是 leader 负责读写，其余 follower 照抄；跟得上的进 ISR。leader 挂了从 ISR 里挑新 leader。`acks=1` 只要 leader 写进去就报成功，换 leader 时会丢；`acks=all` 要 ISR 全部写完才报成功，没确认的会重发，换 leader 也不丢。`min.insync.replicas` 只管 `acks=all`：ISR 不够就拒绝写。

## 1. 五条要点

**① 三个字段：`Leader` 和 `Isr` 会变，`Replicas` 不变**

describe 输出里，这三个字段后面的数字都是 **broker 编号**（机器），不是分区号。

| 字段 | 意思 | 停机时会变吗 |
|---|---|---|
| `Leader` | 现在谁负责这个分区的读写 | 会：leader 挂了从 ISR 里挑新的 |
| `Replicas` | 副本放在哪几台；排第一的是**首选 leader** | **不会**：建 topic 时定好的 |
| `Isr` | 现在**跟得上 leader** 的副本（含 leader 自己）。不只是「活着」 | 会：停了或卡住超过约 9 秒就移出，追平后加回 |

- 按分区分 leader：Kafka 建 topic 时把首选 leader 错开，每台各当一部分分区的 leader，读写压力分散。
- 首选 leader 回来后约 5 分钟拿回 leader，或手动 `kafka-leader-election`。
- **挂了 vs 掉队**：挂了的 broker 不会是任何分区的 leader；只是不在某分区的 ISR 里，说明它在那个分区上掉队，人还活着。
- `Leader: none  Isr: 1`：ISR 最后一员挂了，别人没资格上任，分区离线（读写都不行），等它回来。
- 控制器要过半在线：这个集群 3 台都兼任控制器，停 2 台就不能选 leader。别同时停 2 台。
- 和 RocketMQ 对照：`SYNC_MASTER` ≈ `acks=all`，`ASYNC_MASTER` ≈ `acks=1`；RocketMQ 按整台 broker 分主从，Kafka 按分区。

**② 只从 ISR 选 leader，为的是不丢已确认的消息**

- `acks=all` 的「成功」只保证 ISR 里每个副本都有。掉队的副本可能缺着已确认的消息。
- 掉队副本**没法先追平再上任**：副本只从 leader 抄，leader 挂了它就没数据源，只能带着缺的数据上任，已确认的就丢了。
- 所以默认 `unclean.leader.election.enable=false`：宁可分区暂时没 leader，也不丢已确认的消息。和心跳无关：心跳判断死活，ISR 判断数据跟没跟上。
- unclean 选主不比谁数据多，挑第一个活着的副本上任，一定丢已确认的消息。订单用 false（默认），可丢的埋点可以 true。

**③ 截断：按「代数 + offset」对齐**

- 每换一代 leader，`leader-epoch-checkpoint` 多一行「第几代　从哪个 offset 开始」。
- 「follower 抄到 offset X」= X 已经有了，新 leader 从 **X+1** 写。
- 旧 leader 回来问新 leader「第 N 代从哪开始」，得到 X+1，把自己 X+1 以后的**截掉**，再从新 leader 抄。不比内容。
- 例：follower 抄到 2000，旧 leader 写到 2005，新 leader 又写 4 条 → 新消息 2001–2004；旧 leader 截掉 2001–2005，再抄 2001–2004。
- 确认和抄写都按批：一批要么整批抄到、整批确认，要么都没有。

**④ `acks` 和 `min.insync.replicas`**

| acks | 什么时候回「成功」 | 换 leader 时 |
|---|---|---|
| `0` | 不等，发出去就算 | 可能丢 |
| `1` | leader 自己写进去就回 | **会丢**：新 leader 没有的，旧 leader 回来后被截掉，生产者不知道 |
| `all` | ISR **全部**写完才回（3.0 起默认） | **不丢**：没确认的生产者会重发 |

- `acks=all` 等的是 ISR **全部**，不是凑够 `min.insync` 个。`min.insync` 只是门槛：ISR 少于它就拒绝写（`NOT_ENOUGH_REPLICAS`）。
- `min.insync.replicas` **只管 `acks=all`**，`acks=1` 不受它管。
- **`acks=all` 不丢靠生产者重发**，不是靠副本同步：follower 没抄完 leader 就不回成功，消息还在 Java 生产者内存里；换 leader 后整批重发。
- **重发不重复靠幂等**：batch 带 producerId + 序号，新 leader 抄数据时也抄到了，认得出「这批我有了」。`acks=all` 管不丢，幂等管不重。业务自己再 `send()` 或生产者重启后补发，幂等防不住。
- 慢副本拖慢 `acks=all`：还在 ISR 里就得等它，直到持续跟不上约 30 秒（`replica.lag.time.max.ms`）被移出。
- 生产者自己也被 kill 了：没确认的消息没了，但它从没被告知成功，源数据还在就能补发。

| 副本数 / min.insync | 挂 1 台后 ISR | `acks=all` 能写吗 | 每条确认的消息至少几份 |
|---|---|---|---|
| 3 / 1 | 2 | 能 | 1（再坏一台就悄悄退化成单份） |
| **3 / 2（推荐）** | 2 | **能** | **2**（再坏一台就明确拒绝） |
| 3 / 3 | 2 | 不能 | — |
| 2 / 2 | 1 | 不能 | — |
| 2 / 1 | 1 | 能 | 1 |

**`min.insync` 越大越安全，越小越不容易停写。3 / 2 是平衡点。** 副本 1 时 `acks=all` 就等于 `acks=1`。

**⑤ 失败 vs 丢失；`TimeoutException` 就是失败**

| | 失败 | 丢失 |
|---|---|---|
| 生产者知道吗 | 知道，回调报异常 | 不知道，以为成功了 |
| 能补救吗 | 能：重试、落本地、告警 | 不能 |
| 典型配置 | `acks=all` + `min.insync=2` | `acks=1` + 换 leader |

- 回调里不处理异常，「失败」在业务上就等于「丢了」。
- `TimeoutException: Expiring N record(s) ... ms has passed since batch creation` 只说超时，不说原因。原因在生产者 Sender 的 WARN 里：

| WARN | 原因 | 去查什么 |
|---|---|---|
| `NOT_ENOUGH_REPLICAS` | ISR 少于 `min.insync.replicas`，broker 拒绝写 | describe 看 Isr，哪几台掉队 |
| `Disconnected from node N` / `NETWORK_EXCEPTION` / `NOT_LEADER_OR_FOLLOWER` + `request metadata update` | 连不上 leader 或 leader 在换 | broker N 的状态、网络；新 leader 选出来没有 |
| `LEADER_NOT_AVAILABLE` | 分区没有 leader（离线） | ISR 是否只剩一个挂掉的 |

- `NOT_LEADER_OR_FOLLOWER` = 在换 leader，broker 活着。`delivery.timeout.ms`（默认 2 分钟）内换好则业务无感；超过回调报 `TimeoutException`；故障久了 32 MB 缓冲区堆满，`send()` 本身卡最多 60 秒（`max.block.ms`）。

## 2. 我错过的点

| 题 | 我答的 | 应该是 |
|---|---|---|
| 预测：停机后 | broker「被踢出组」 | 那是消费组的说法，这里是被移出 **ISR** |
| 课后 1 | ISR 是存活机器名单；「分区 3 的 leader 变成了 2」；Replicas 5 分钟后恢复；checkpoint 没答 | 跟得上的名单；分区号和 broker 编号是两套（没有分区 3）；Replicas 从不变 |
| 课后 2 | `min.insync=3` 时 `acks=all` 一直等不丢、`acks=1` 会丢；WARN 没看懂 | `acks=all` **失败**（拒绝写，30 秒后超时）；`acks=1` **成功**，`min.insync` 管不到 |
| 课后 3 | 答不出 | `acks=1` 报成功却被截掉；`acks=all` 没确认就重发 |
| 第 2 轮 | 只从 ISR 选是因为有心跳检查；`TimeoutException` 不是失败；「抄到 104」新 leader 从 104 写；2 副本 / `min.insync=2` 停 1 台没答 | 为了不丢已确认的；超时就是失败；从 105 写；ISR 剩 1 < 2，停写 |
| 第 3 轮 | 掉队副本能先追平再上任；3/1 最安全；`acks=all` 断电时已收到成功、靠同步不丢；想用 `min.insync=1` 减少报警 | 没数据源追不平；3/2 最安全；没收到成功，靠重发；调小会丢 |
| 第 4 轮 | 把掉队当挂了；以为 `acks=all` 会丢；不知道幂等去重；unclean 挑数据最全的；没看出副本 1 是要害；把换 leader 当全挂；漏副本数和回调处理 | 见 `exams/lesson-7-quiz-round4.md` |

通用的一条：**分清两套编号、两种「掉」**：分区号和 broker 编号；挂了和掉队；失败和丢失。

## 3. 结果速查

条件：3 台 broker（都兼任控制器），topic 3 分区 3 副本。故障用 `docker stop` / `kill` / `pause`。

| 步骤 | 结果 |
|---|---|
| 建 topic | 3 个分区的 leader 分别在 kafka-1、2、3；Replicas / Isr 都是 3 台 |
| 停 kafka-3 | 原 leader 在 kafka-3 的分区 2 换了 leader；3 个分区 Isr 都剩 2 台；Replicas 不变。正常关机先交出 leader，立刻生效 |
| `min.insync=3`，`acks=all` | WARN 刷 `NOT_ENOUGH_REPLICAS`，约 30 秒后回调 `TimeoutException`（失败） |
| `min.insync=3`，`acks=1` | 约 0.3 秒成功 |
| kafka-3 回来 | Isr 马上恢复 3 台；leader 没马上回去，之后换回。checkpoint 多 `1 2`（第 1 代从 offset 2 开始），kafka-3 上再多 `2 4` |
| `acks=1`：冻住 kafka-3、写 5 条、杀 leader kafka-2 | 报成功 5 条；最后两台都只有 **3 条**，5 条永久丢失；kafka-3 checkpoint `1 3` |
| `acks=all`：同样故障 | 约 14 秒后 5 条成功（WARN `Disconnected from node 2`），最后两台都有 **8 条**，一条不丢 |

`acks=1` 丢的过程：kafka-3 冻住不到 9 秒还在 ISR → 5 条写进 leader kafka-2 就回成功 → kafka-2 被杀，kafka-3 当选但只有前 3 条 → kafka-2 回来按 `1 3` 截掉 offset 3–7。

## 4. 连回生产

- **选型**：
  - 重要数据（订单、支付）：`acks=all` + 副本 3 + `min.insync=2`，挂 1 台不丢也不停写。
  - 可丢的日志埋点：`acks=1`（甚至 0），配大 `batch.size` 加压缩。
  - 2 台的测试环境：`acks=all` + `min.insync=1`，挂 1 台时只剩一份。
- **出票结果 topic 参考配置**：副本 3、`min.insync=2`、`acks=all`、幂等 true、unclean false、`delivery.timeout.ms` 约 5 分钟（默认 2 分钟正好卡在 1–2 分钟抖动的边上）。**回调成功后才回复上游**；失败记日志、落本地 / 死信、补发、告警，下游按单号幂等；回调里不要阻塞。
- **少报警又不丢，别靠调小 `min.insync`**：
  1. 别让 2 台同时挂：broker 分散机架 / 可用区（`broker.rack`）；ISR 收缩（UnderReplicatedPartitions）就告警。
  2. 生产者扛住短故障：调大 `delivery.timeout.ms`；回调里落本地 / 死信再补发；按失败数告警。
- 生产者相关默认值：`acks=all`、`enable.idempotence=true`、`retries` 约无限、`delivery.timeout.ms=120000`、`request.timeout.ms=30000`、`retry.backoff.ms=100`、`buffer.memory=32 MB`、`max.block.ms=60000`。

## 5. 这次没测、别当结论的

- unclean 选主：只讲了，没开过。
- 慢副本拖慢 `acks=all` 约 30 秒：配置含义，没测。
- 机架感知（`broker.rack`）：没测。
- 第 7、8 步的条数和 checkpoint 是集群停机后直接读数据卷得到的，不是消费者读出来的。

## 6. 自测题（先答再展开）

⚠️ = 我当时答错或没答出的题。

<details>
<summary>1. ⚠️ describe 输出 Partition: 2  Leader: 1  Replicas: 3,1,2  Isr: 1,2。这行说明了什么？</summary>

分区 2 的副本放在 kafka-3、1、2 上，首选 leader 是 kafka-3；现在 leader 是 kafka-1（说明 kafka-3 不在了或刚回来还没拿回 leader）；跟得上的只有 kafka-1、2，kafka-3 不在 ISR 里。
</details>

<details>
<summary>2. ⚠️ 停掉一台 broker 再启动回来，Leader、Replicas、Isr 三个里哪个永远不变？哪个回来后马上恢复？哪个要等？</summary>

Replicas 永远不变。Isr 追平后马上恢复。Leader 要等 broker 每 5 分钟的检查才回到首选 leader，或者手动 `kafka-leader-election`。
</details>

<details>
<summary>3. ⚠️ 一台 broker 进程还活着，但 GC 卡了 20 秒。它还在 ISR 里吗？</summary>

不在。ISR 是「跟得上 leader」的名单，不是「活着」的名单。卡住超过阈值（本集群约 9 秒）就被移出，恢复并追平后再加回。
</details>

<details>
<summary>4. ⚠️ 副本 3、min.insync.replicas=3，停掉一台。acks=all 和 acks=1 各发 1 条，结果分别是？</summary>

acks=all 失败：broker 拒绝写（`NOT_ENOUGH_REPLICAS`），生产者重试到 `delivery.timeout.ms` 后回调收到 `TimeoutException`。acks=1 成功：`min.insync.replicas` 只管 acks=all。
</details>

<details>
<summary>5. ⚠️ 回调报 TimeoutException: Expiring 1 record(s)，怎么查真正原因？</summary>

看生产者日志里 Sender 的 WARN，比如 `NOT_ENOUGH_REPLICAS`（副本不够）或 `Disconnected from node N`（连不上 leader）。回调只说超时，不说为什么。
</details>

<details>
<summary>6. ⚠️ acks=1，leader 写完回了成功，follower 还没抄，leader 就挂了，follower 接班。那几条消息会怎样？</summary>

丢了。新 leader 没有这些消息；旧 leader 回来变成 follower，按新 leader 的 leader-epoch 记录把多出来的部分截掉。生产者以为成功了，不会重发。
</details>

<details>
<summary>7. ⚠️ 同样的故障换成 acks=all，为什么不丢？代价是什么？</summary>

ISR 全部写完才回成功；故障时那几条没被确认，还留在生产者手里，换了 leader 后重发到新 leader。代价是这次等了十几秒（发现断开、找新 leader、重发），平时每条也要多等 follower 抄完。
</details>

<details>
<summary>8. 副本数 3、min.insync.replicas=2，最多停几台还能用 acks=all 写？停 2 台会怎样？</summary>

最多停 1 台。停 2 台 ISR 只剩 1，少于 2，acks=all 的写入全部被拒；acks=1 仍能写，但只有一份，风险很大。
</details>

<details>
<summary>9. ⚠️ ISR 是 1,2，kafka-3 掉队。kafka-1 挂了，为什么不能让 kafka-3「先追平再当 leader」？</summary>

副本只从 leader 抄数据，leader 挂了 kafka-3 就没有数据源。让它上任只能带着缺的数据，已确认的消息会丢；所以只从 ISR 选（`unclean.leader.election.enable=false`）。
</details>

<details>
<summary>10. ⚠️ acks=all，leader 写完、follower 还没抄，leader 断电。生产者那一刻收到成功了吗？消息最后怎么进 Kafka 的？</summary>

没收到成功（要 ISR 全写完才回）。消息还在生产者手里，换 leader 后生产者重发给新 leader。
</details>

<details>
<summary>11. ⚠️ 副本 3 时，min.insync 设 1 和设 2，挂 1 台后都能写。哪个更安全？为什么？</summary>

设 2。再坏一台时，设 2 会明确拒绝写；设 1 会照样写进只剩一份的 leader，这台再挂就丢。
</details>

<details>
<summary>12. ⚠️ 凌晨 2 台宕机导致大量 TimeoutException，有人提议把 min.insync 改成 1。你怎么回？</summary>

不行：报警少了，但只剩 1 台时照写，再挂就丢已确认的消息。应该：broker 分散机架/可用区 + ISR 收缩就告警，防 2 台同时挂；生产者调大 `delivery.timeout.ms`、回调里落本地/死信补发、按失败数告警。
</details>

<details>
<summary>13. follower 抄到 offset 2000，旧 leader 写到 2005，新 leader 又写 4 条。新消息占哪些 offset？旧 leader 回来截掉哪些？</summary>

新消息 2001–2004；旧 leader 截掉 2001–2005，再从新 leader 抄 2001–2004。依据 `leader-epoch-checkpoint` 的「第 N 代　从 2001 开始」。
</details>

<details>
<summary>14. ⚠️ describe 里 kafka-2 不在分区 0 的 ISR 里，但它是分区 1 的 leader。kafka-2 挂了吗？</summary>

没挂。挂了的 broker 不可能当 leader；它只是在分区 0 上掉队。
</details>

<details>
<summary>15. ⚠️ acks=all，新 leader 已经抄到这一批、只是确认没回到生产者，生产者重发。会写出两份吗？</summary>

不会。batch 带 producerId + 序号，新 leader 抄数据时也拿到了这份状态，认出这批已有，直接回成功（幂等）。但业务自己再 `send()` 或生产者重启后补发，幂等防不住。
</details>

<details>
<summary>16. ⚠️ 日志刷了 50 秒 NOT_LEADER_OR_FOLLOWER，回调没有失败。发生了什么？持续 5 分钟会怎样？</summary>

换 leader 了，broker 活着；生产者刷新元数据后重发成功，没超过 `delivery.timeout.ms`（2 分钟）所以无感。持续 5 分钟：消息满 2 分钟后回调报 `TimeoutException`；缓冲区堆满时 `send()` 还会卡最多 60 秒。
</details>

<details>
<summary>17. ⚠️ 出票结果 topic：挂 1 台不停写、已告诉上游成功的不能丢、扛 1–2 分钟抖动。给出配置和回调处理。</summary>

副本 3、`min.insync=2`、`acks=all`、幂等 true、unclean false、`delivery.timeout.ms` 约 5 分钟；回调成功后才回复上游；失败记日志 + 落本地 / 死信 + 补发 + 告警，下游按单号幂等。
</details>

## 7. 命令与材料

| 想做什么 | 命令 |
|---|---|
| 切到 3 节点集群 | `cd bootcamp-framework/doc/docker/kafka && docker compose stop && docker compose -f docker-compose.cluster.yml up -d --wait` |
| 切回单节点 | 同目录 `docker compose -f docker-compose.cluster.yml stop && docker compose up -d --wait` |
| 看 Leader / Replicas / Isr | `bin/k kafka-topics --describe --topic <t>` |
| 指定副本放哪几台 | `bin/k kafka-topics --create --topic <t> --replica-assignment 2:3 --config min.insync.replicas=1` |
| 改 / 删 topic 的 min.insync | `bin/k kafka-configs --alter --entity-type topics --entity-name <t> --add-config min.insync.replicas=3`（删用 `--delete-config min.insync.replicas`） |
| 立刻把 leader 换回首选 | `bin/k kafka-leader-election --election-type preferred --all-topic-partitions` |
| 控制器状态 | `bin/k kafka-metadata-quorum describe --status` |
| 看 leader 换代记录 | `docker exec bootcamp-kafka-1 cat /var/lib/kafka/data/<t>-<分区>/leader-epoch-checkpoint` |
| 用指定 acks 发 N 条 | `bin/learn AcksProducer <topic> <acks> <条数>` |
| 模拟卡顿 / 断电 / 恢复 | `docker pause` / `docker kill` / `docker unpause` |

- 第 4 轮理解检查（8 题、逐题讲评、4 个追问）：[`exams/lesson-7-quiz-round4.md`](../../exams/lesson-7-quiz-round4.md)。
