# 第 1 课：第一条消息

**状态**：10-10 完成（课后 3 题已讲评）。

**一句话**：分区是一个只能往末尾追加的日志，offset 是消息在分区里的序号。读消息不会删消息，消费者只是记住自己读到了第几条。

## 1. 五条要点

**① 五个词，和 RocketMQ 一一对应**

| Kafka | RocketMQ 里对应的 | 一句话 |
|---|---|---|
| broker | broker | 存消息的服务器进程 |
| topic | topic | 一类消息的名字 |
| 分区 partition | 队列 MessageQueue | topic 被切成几份，每份是一个只能在末尾追加的日志 |
| offset | 队列里的 offset | 消息在分区里的序号，每个分区各自从 0 开始 |
| controller | NameServer | 管元数据：有哪些 topic、分区在哪台 broker |

**② offset 只在分区内有意义**

- 每个分区各自从 0 开始编号。分区 0 和分区 1 的 offset 3 不是同一条。
- 实测：`kafka-get-offsets` 显示 `hello:0:0`、`hello:1:6`、`hello:2:0`，6 条全在分区 1。

**③ 不带 key 时，生产者粘在一个分区**

- 往一个分区写满约 `batch.size`（默认 16 KB）字节，才换下一个分区。几行短文本全进了同一个分区。
- 为了效率：一个请求带一大批消息，比每条换一个分区单独发省得多。
- 「轮流分配」是 Kafka 2.4 之前的老行为。现在想轮流要显式指定 `RoundRobinPartitioner`。

**④ 读消息不删消息**

- 提交位点只是一张书签，记录「某个消费组读到哪了」。
- 删除只看保留策略（默认 7 天，按整个文件删），和有没有人读、有没有提交都无关。
- 所以不同的消费组可以各自把同一份数据完整读一遍。「读完就删」的是 RabbitMQ 这类传统队列。RocketMQ 也是按保留时间删（`fileReservedTime`）。

**⑤ 没有书签的消费者，默认从最新开始读**

- `auto.offset.reset` 默认 `latest`：只读启动之后新来的。`--from-beginning` 等于设成 `earliest`。
- 它只在**没有书签**时才起作用（第 2 课）。

## 2. 我错过的点

| 题 | 我答的 | 应该是 |
|---|---|---|
| 5 条消息落在哪 | 预测轮流落在 3 个分区 | 粘性分区，全进分区 1。观察对了，预测错得有价值 |
| 第 2 步从哪读 | 从头读 | 从最新读。能看到消息只是因为消费者比生产者先启动 |
| 消息什么时候删 | 提交位点之后从 broker 移除 | 位点只是书签，删除只看保留时间 |
| offset 是不是每个分区各自编号 | 猜对了，没看出来 | 对。所有消息都在分区 1，没法对比，用 `kafka-get-offsets` 验证 |

## 3. 结果速查

条件：topic `hello`，3 个分区。不带 key 发 5 条短文本。

| 操作 | 结果 |
|---|---|
| 不带 key 发 5 条 | 全进分区 1 |
| 消费者先启动、不带 `--from-beginning` | 读到启动后发的 5 条 |
| 不带 `--from-beginning` 再启动一次 | 什么都不输出，只等新消息 |
| 带 `--from-beginning` | 读到全部，读过的还在 |
| `kafka-get-offsets` | `hello:0:0`、`hello:1:6`、`hello:2:0` |

## 4. 连回生产

- RocketMQ 的经验能直接迁移：分区就是队列，书签就是消费进度，按保留时间删。
- 不带 key 时消息会集中在一个分区一段时间，这是粘性分区的正常行为（深度实验 3 测了 64 MB 时会停多久）。
- 新起的消费组默认看不到历史消息。要补历史数据，第一次启动就得配 `earliest`。

## 5. 这次没测、别当结论的

- 粘性分区换分区的精确规则（字节计数、1 倍还是 2 倍）：这课没测，见深度实验 3。
- 保留期到了按文件删：这课没测，见第 4 课。

## 6. 自测题（先答再展开）

⚠️ = 我当时答错的题。

<details>
<summary>1. ⚠️ 一个 topic 有 3 个分区，你不带 key 连续发 100 条很短的消息，它们大概会怎么分布？</summary>

几乎都在同一个分区。100 条短消息加起来远不到 16 KB，粘性分区器不会换分区。
</details>

<details>
<summary>2. ⚠️ 一个新的消费组，不带 --from-beginning 启动，topic 里已经有 1000 条旧消息。它会读到几条？</summary>

0 条。没有书签时默认从最新开始，只读之后新来的。
</details>

<details>
<summary>3. ⚠️ 某个消费组把所有消息都读完并提交了位点。另一个新组还能读到这些消息吗？</summary>

能，只要还在保留期内。提交位点不删除消息，每个组各读各的。
</details>

<details>
<summary>4. 分区 0 和分区 1 各有一条 offset 为 3 的消息，它们是同一条吗？</summary>

不是。offset 只在分区内有意义，每个分区各自从 0 开始编号。
</details>

## 7. 命令与材料

| 想做什么 | 命令 |
|---|---|
| 建 topic / 看分区 | `bin/k kafka-topics --create --topic <t> --partitions 3`；`bin/k kafka-topics --describe --topic <t>` |
| 发消息（交互式） | `bin/k kafka-console-producer --topic <t>` |
| 轮流发到每个分区 | 加 `--command-property partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner` |
| 读消息并显示分区和 offset | `bin/k kafka-console-consumer --topic <t> [--from-beginning] --formatter-property print.partition=true --formatter-property print.offset=true` |
| 每个分区的「下一个 offset」 | `bin/k kafka-get-offsets --topic <t>` |
| 看磁盘上的段文件 | `bin/k kafka-dump-log --files /var/lib/kafka/data/<t>-0/00000000000000000000.log --print-data-log` |
| 网页看消息 | http://127.0.0.1:8895 → Topics → `<t>` → Messages |

- 命令都在 仓库根目录 下运行。同一现象的更大规模实测：`notes/stage-0.md` 的 E0.2（300 条无 key 消息全进一个分区）。
