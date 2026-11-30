# 第 3 课：key 与消息顺序

**状态**：10-12 上课和讲评（课后 3 题、追问 2 个）；10-28 追问 4 个。

**一句话**：同一个 key 进同一个分区，所以同一个 key 有序，但 Kafka 只保证分区内有序。扩分区会让 key 换分区，打乱顺序；新分区没有书签，默认 `latest` 会静默跳过消费者发现它之前写入的消息，LAG 还是 0。

## 1. 五条要点

**① 同 key 同分区，只保证分区内有序**

- 分区 = hash(key) % 分区数。分区数不变，同一个 key 永远进同一个分区。
- 不同 key 之间、不同分区之间没有任何顺序保证。消费者一个分区一个分区地拉，整体输出按分区成块交错。
- 要全局有序只能用 1 个分区，代价是组里只能 1 个消费者干活。
- 典型用法：key = 订单号。同一个订单的「创建、支付、出票」进同一个分区，由同一个消费者按顺序处理。
- 和 RocketMQ 对照：RocketMQ 要自己写 `MessageQueueSelector` 选队列，Kafka 传一个 key 就行。

**② 扩分区会让 key 换分区**

- 除数从 3 变成 4，余数大多会变。3 → 4 理论上约 3/4 的 key 换分区（实测 5 个换了 3 个）。
- 同一订单的旧事件在旧分区、新事件在新分区，两个分区之间没有顺序：
  - 业务校验拒绝：「未支付不能改签」，报错或进死信。
  - 状态倒退：先写「已改签」，晚到的「已支付」把状态覆盖回去。
- 对策：
  1. 分区数一开始留够余量，按 key 保序的 topic 尽量不扩。
  2. 必须扩时：停生产者 → 等组把旧分区读完（LAG = 0）→ 扩分区 → 恢复生产。
  3. 或新建一个分区更多的 topic，整体切过去。
  4. 消费端兜底：状态机校验加版本号，乱序事件丢弃或稍后重试。

**③ 新分区的消息会被静默跳过：两层原因**

- **元数据 5 分钟才刷新**：一直在跑的客户端每 5 分钟（`metadata.max.age.ms`）才知道分区数变了；新启动的进程立刻知道。生产者往往比消费者先知道。
- **没书签就走 `auto.offset.reset`**：消费者分到新分区时，组在这个分区没有书签。默认 `latest`，起点定在**拿到分区那一刻**的末尾，之前写进去的被跳过。

| 时刻 | 发生的事 | 新分区 3 |
|---|---|---|
| T0 | 分区数 3 → 4 | 空，末尾 0 |
| T1 | 生产者先刷新元数据，开始往分区 3 写 | 写入 offset 0、1 |
| T2（≤ 5 分钟后） | 消费者发现分区 3，**没书签**，按 `latest` 定在末尾 2 | 末尾 2 |
| T2 之后 | 从 2 读，提交书签 2 → LAG = 2 − 2 = 0 | offset 0、1 被跳过 |

- **组不会自己回头读**：消费者只往前读；`auto.offset.reset` 只在没有书签时生效一次。T2 提交过书签后，事后改成 `earliest` 也没用。
- **监控看不出来**：LAG 只衡量书签离末尾多远，不管书签之前的消息有没有被读过。没有报错，LAG = 0。
- **为什么默认 `latest`**：它是为「新服务接入老 topic、不想重放 7 天历史」设计的。broker 分不清「新组接老数据」和「老组遇到新分区」，两者都是「这个 key 没有书签」。

**④ 防丢配 `earliest`；跳过 ≠ 删除**

| | `latest`（默认） | `earliest` |
|---|---|---|
| 没书签时起点 | 拿到分区那一刻的末尾 | 磁盘上现存最早的一条 |
| 新分区的 offset 0、1 | 被跳过 | 正常读到 |

- `earliest` 的代价：全新的组第一次上线会把保留期内的历史全读一遍。不想重放就上线前 `--reset-offsets --to-latest` 先设好书签。对已有书签的老组没有影响。
- 还有一个取值 `none`：没书签直接抛异常，由业务决定。
- **跳过的是书签，不是消息**：消息还在 broker 上，保留期内停组后 `--reset-offsets --topic <t>:<分区> --to-earliest` 能补读。过了保留期才真没了。
- 配法：kafka-clients `auto.offset.reset=earliest`；Spring Boot `spring.kafka.consumer.auto-offset-reset=earliest`；Flink Kafka Source 不读这个参数，要用 `OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST)`。

**⑤ 书签的样子、offset 的含义、重复从哪来**

- **书签**：`__consumer_offsets` 里一条消息，key =（group, topic, partition），value = offset、leaderEpoch、metadata、commitTimestamp 等。每次提交追加一条，以最新为准，旧的被 compaction 清理。
- 新分区在组第一次提交之前**根本没有这条记录**，不是一条空记录。原有分区的书签不受扩分区影响。
- **书签就是消息 offset**，意思是「下一条要读的序号」。`offset: 4` 表示 0–3 已读完。offset 由 broker 按分区从 0 递增分配，不重复用，删了也不重新编号；用了事务或 compaction 可能有空号，但一定递增。
- **重复来自重发，不来自编号**：
  - 生产者内部自动重试：幂等（3.0 起默认开）按（生产者 ID，分区，生产者序号）去重，不会重复。
  - 业务代码调两次 `send()` 或重启后再发：Kafka 当两条新消息。不带 key 时可能落在不同分区。幂等防不住。
  - 消费端：处理完但书签没提交就重平衡或崩溃，接手的人重读（至少一次）。
  - 所以默认按「可能重复」设计，在**消费端做幂等**（业务唯一 ID 判重，或 upsert）。

## 2. 我错过的点

| 题 | 我答的 | 应该是 |
|---|---|---|
| 课后 2：扩分区后谁换了分区 | 只有 order-1 | 5 个换了 3 个。order-2、3 进了新分区 3，一直开着的消费者没收到，所以没看到 |
| 课后 3：一直开着的消费者少了 2 条 | 非常困惑 | 两层：元数据 5 分钟才刷新；发现了也按 `latest` 从末尾起步 |
| 追问 1 | 以为跳过就「永久」找不回 | 消息还在，保留期内能 `--reset-offsets` 补读 |
| 追问 2 | 分区 3 从没人消费过，消费者应该能读到 0、1 | Kafka 不记「哪条被消费过」，只记组的书签 |
| 追问 3、4 | 新分区有一条「空」书签；书签 offset 是书签自己的编号 | 根本没有记录；就是消息序号 |
| 追问 5 | 幂等能防住所有重复 | 只防同一实例、同一分区的内部重试 |

课后 1（分区内有序、整体无序）答对。

## 3. 结果速查

条件：topic `orders`，3 个分区，key = 订单号，发 10 条后扩到 4 个分区，5 个订单各发一条 `changed`。

| 分区 | 按 offset 排的内容 |
|---|---|
| 0 | order-2 created、order-3 created、order-2 paid、order-3 paid |
| 1 | order-1 created、paid、ticketed、refunded |
| 2 | order-4 created、order-5 created、**order-1 changed**、order-4 changed、order-5 changed |
| 3（扩出来的） | **order-2 changed、order-3 changed** |

| key | 3 个分区时 | 4 个分区时 |
|---|---|---|
| order-1 | 1 | 2（换了） |
| order-2 | 0 | 3（换了） |
| order-3 | 0 | 3（换了） |
| order-4、order-5 | 2 | 2 |

- 一直开着的消费者收到 3 条 `changed`；带 `--from-beginning` 重读收到 5 条。
- 具名组实测（g-newp2）：扩分区约 300 秒后才分到新分区，之前写的那条没读到，书签停在它后面，LAG = 0。
- 全新组 g-new-dry 不带 `--from-beginning`：15 条消息都在，一条没读到，4 个分区的书签都落在末尾，LAG 全是 0。
- 用一次性组把分区 3 的书签从 2 拨回 0，读到了 `order-2 changed`、`order-3 changed`。

## 4. 连回生产

- 一直在跑的服务扩分区，生产者照常在写，新分区最开始那几分钟的消息会静默丢掉。kafka-clients 默认 `latest`，Spring Boot 也不改。**消费者配 `earliest`**。
- 扩分区前先想：这个 topic 有没有按 key 保序的业务。有的话按「停写 → 读完 → 扩 → 恢复」做。
- 消费端按「可能重复」设计：带业务唯一 ID，处理前判重。

## 5. 这次没测、别当结论的

- 一直开着的消费者到底是没发现分区 3，还是发现了但从末尾起步：停得早（扩分区后约 95 秒），分不清。结果一样。
- 事务、`read_committed` 做恰好一次：只提了，没测。
- 3 → 4 约 3/4 的 key 换分区：理论值，只用 5 个 key 实测。

## 6. 自测题（先答再展开）

⚠️ = 我当时答错或没想到的题。

<details>
<summary>1. 一个 topic 有 6 个分区，用订单号做 key。为什么同一个订单的事件一定由组里同一个消费者按顺序处理？什么情况下这条不成立？</summary>

同一个 key 进同一个分区，一个分区同一时刻只交给组里一个消费者，分区内有序。扩分区后同一个 key 会换分区，新旧事件分在两个分区，这条就不成立了。
</details>

<details>
<summary>2. ⚠️ 某服务的消费者没配 auto.offset.reset，运维把 topic 从 4 个分区扩到 8 个，生产者一直在写。会发生什么？看 LAG 能发现吗？</summary>

新分区在消费者发现之前（最长约 5 分钟）写入的消息会被跳过，因为默认是 `latest`。LAG 显示 0，看不出来。
</details>

<details>
<summary>3. 想让一个 topic 的所有消息全局有序，怎么做？代价是什么？</summary>

只用 1 个分区。代价是同一个组里只能有 1 个消费者干活，吞吐上不去。
</details>

<details>
<summary>4. ⚠️ topic 从 3 个分区扩到 4 个，5 个订单 key 大概会有几个换分区？换了分区的订单会出什么问题？怎么扩才安全？</summary>

理论上约 3/4（实测 5 个换了 3 个）。同一订单的旧事件在旧分区、新事件在新分区，两个分区间没有顺序保证：可能「未支付不能改签」被拒，或状态被晚到的旧事件覆盖回去。安全做法：停生产者 → 等 LAG = 0 → 扩分区 → 恢复生产；或整体切到新 topic；消费端用状态机加版本号兜底。
</details>

<details>
<summary>5. ⚠️ 上题中新分区被跳过的消息，还能找回吗？怎么找？</summary>

能，只要还在保留期内。消息还在 broker 上，被越过的只是书签：先停组内消费者，再 `kafka-consumer-groups --reset-offsets --group <g> --topic <t>:<分区> --to-earliest --execute`。
</details>

<details>
<summary>6. ⚠️ 扩分区后、组还没读到新分区时，__consumer_offsets 里这个分区的书签是什么样？</summary>

没有任何记录。组第一次分到它、按 `auto.offset.reset` 定好起点并提交后，才写入第一条 key =（组, topic, 分区）的记录。
</details>

<details>
<summary>7. 书签 value 里 offset: 4 是什么意思？</summary>

这个组在这个分区下一条要读 offset 4 的消息（已经读完 0–3）。它就是消息序号，不是书签自己的编号。
</details>

<details>
<summary>8. ⚠️ 已经开了幂等，为什么分区 1 和分区 2 里还会出现内容相同的两条消息？</summary>

幂等只去重同一个生产者实例、同一个分区的内部重试。业务代码自己调了两次 send()（或重启后重发），Kafka 当成两条新消息；不带 key 时两次可能分到不同分区。要在消费端用业务唯一 ID 做幂等。
</details>

<details>
<summary>9. ⚠️ 某组已经因为 latest 跳过了新分区的前 2 条，事后把配置改成 earliest 并重启，能补回来吗？</summary>

不能。`auto.offset.reset` 只在没有书签时生效，而这个组在新分区上已经提交过书签了。只能手动 `--reset-offsets`。
</details>

## 7. 命令与材料

| 想做什么 | 命令 |
|---|---|
| 发带 key 的消息（冒号前是 key） | `printf 'order-1:paid\n' \| bin/k kafka-console-producer --topic orders --reader-property parse.key=true --reader-property key.separator=:` |
| 读消息并打印 key、分区、offset | `bin/k kafka-console-consumer --topic orders --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true` |
| 扩分区 | `bin/k kafka-topics --alter --topic orders --partitions 4` |
| 补读某个分区（先停组内消费者） | `bin/k kafka-consumer-groups --reset-offsets --group <g> --topic orders:3 --to-earliest --execute` |
| 看原始书签记录 | `docker exec bootcamp-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic __consumer_offsets --from-beginning --formatter org.apache.kafka.tools.consumer.OffsetsMessageFormatter` |

