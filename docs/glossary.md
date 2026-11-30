# 术语表

按第一次出现的课排列。每课新增的词会补在后面。

## 第 1 课

| 术语 | 解释 |
|---|---|
| broker | 存消息的服务器进程。本地环境只有一台。 |
| topic | 一类消息的名字，比如 `hello`。 |
| 分区 partition | topic 被切成的几份。每份是一个只能在末尾追加的日志文件。对应 RocketMQ 的 MessageQueue。 |
| offset | 消息在分区里的序号。每个分区各自从 0 开始编号。 |
| 生产者 producer | 往 topic 里写消息的程序。 |
| 消费者 consumer | 从 topic 里读消息的程序。读消息不会删除消息。 |
| controller | 管元数据的角色：有哪些 topic、每个分区在哪台 broker。对应 RocketMQ 的 NameServer。新版 Kafka 用 KRaft 模式，不再需要 ZooKeeper。 |
| 粘性分区器 sticky partitioner | 不带 key 时的默认分区策略：粘在一个分区上，写满约 `batch.size` 再换下一个。 |
| `batch.size` | 生产者一批消息的大小上限，默认 16 KB。粘性分区器也用它决定什么时候换分区。 |
| RoundRobinPartitioner | 每条消息轮流换一个分区。要显式配置才会用。 |
| 保留策略 retention | 消息保存多久，默认 7 天。到期按整个文件删除，和有没有人读过无关。 |
| `auto.offset.reset` | 没有书签时从哪开始读：`latest`（默认，从最新）或 `earliest`（从最早）。`--from-beginning` 就是设成 `earliest`。 |

## 第 2 课

| 术语 | 解释 |
|---|---|
| 消费组 consumer group | 分工读同一个 topic 的一组消费者。一个分区同一时刻只交给组里一个人；不同组各读一份完整数据。 |
| 已提交位点 committed offset | 书签。按「组 + 分区」记录这个组读到了哪。存在 broker 上，属于整个组，不属于某个消费者。 |
| `__consumer_offsets` | Kafka 内部的 topic，专门存书签。每次提交写一条，key 是 (组, topic, 分区)。 |
| 当前位置 position | 运行中的消费者内存里「下一条从哪读」。默认每 5 秒提交一次，才变成书签。 |
| 自动提交 auto commit | 消费者默认每 5 秒（`auto.commit.interval.ms`）把当前位置提交成书签；正常关闭和再均衡前也会提交一次。 |
| 分配器 assignor | 决定组内谁拿哪些分区。默认 `RangeAssignor`：按顺序切块，3 个分区 2 个人时第一个人拿 2 个。 |
| 至少一次 at-least-once | 消息不丢，但可能重复。消费者被强杀时，最后几秒读过但没提交的消息会被接手的人再读一遍。 |
| LAG | 分区最新 offset 减去书签，即这个组还没读的条数。 |
| 再均衡 rebalance | 组里有人加入或离开时，重新分配分区。 |
| `client.id` | 给客户端起的名字，只用来区分和排查问题。 |
| 组协调者 group coordinator | 负责管理某个消费组的那台 broker：记录成员、发起再均衡、保存书签。 |
| 心跳 heartbeat | 消费者定期告诉组协调者「我还活着」。 |
| `session.timeout.ms` | 多久收不到心跳就判消费者死亡，默认 45 秒。崩溃时要等这么久才会再均衡。 |
| `max.poll.interval.ms` | 两次拉取消息的最大间隔，默认 5 分钟。处理太慢超过它，消费者会被踢出组。 |

## 第 3 课

| 术语 | 解释 |
|---|---|
| key | 消息的键，比如订单号。带 key 时分区 = hash(key) % 分区数，同一个 key 进同一个分区。 |
| 分区内有序 | Kafka 唯一的顺序保证：同一个分区里，消费顺序 = 写入顺序。跨分区没有顺序。 |
| 扩分区 | `kafka-topics --alter --partitions N`。分区数只能增加不能减少，而且会改变 key 到分区的映射。 |
| 元数据 metadata | 客户端缓存的集群信息：有哪些 topic、每个 topic 几个分区、每个分区的 leader 在哪台 broker。 |
| `metadata.max.age.ms` | 客户端多久强制刷新一次元数据，默认 5 分钟。一直在跑的消费者最长要等这么久才知道分区变多了。 |
| 扩分区丢数 | 新分区没有书签，消费者按 `latest` 从末尾起步，发现新分区之前写进去的消息被这个组跳过：消息还在 broker 上，但书签已经越过它们，组不会自己回头读，LAG 却显示 0。对策是消费者配 `auto.offset.reset=earliest`。 |

## 第 4 课

| 术语 | 解释 |
|---|---|
| 段 segment | 分区目录里的一组同名文件：`.log` 存消息，`.index`、`.timeindex` 是索引。文件名是段里第一条消息的 offset，补零到 20 位。 |
| 活跃段 | 正在写入的最新一段。只往它末尾追加。 |
| 滚动 roll | 关掉活跃段、开一个新段。写满 `segment.bytes`（默认 1 GB）或存在超过 `segment.ms`（默认 7 天）时发生。 |
| `retention.ms` | 按时间保留多久，默认 7 天。段里最新一条也超过它，整段删除。可以按 topic 单独配。 |
| `log.retention.check.interval.ms` | broker 多久检查一次有没有段该删，默认 5 分钟，本地环境调成了 30 秒。 |
| `.deleted` | 要删的段先改名加这个后缀，约 1 分钟后（`file.delete.delay.ms`）才真正从磁盘删掉。 |
| 最早 offset（log start offset） | 分区里现存最早一条的 offset。删段后它会往前跳；offset 编号不会重排。 |
| batch（批） | 生产者一次打包发给 broker 的一组消息，磁盘上原样保存。`kafka-dump-log` 里 `baseOffset` 开头的行就是一个 batch 的头。压缩、校验、传输都以 batch 为单位。 |
| `kafka-dump-log` | 直接读磁盘上段文件的工具，不经过消费者。 |
| 书签越界 out of range | 书签比最早 offset 还小，指向的消息已被删除。等同于没有书签，走 `auto.offset.reset`。 |
| `segment.ms` | 段最多写多久就滚动，默认 7 天。和整段删除合在一起，流量小时一条消息最长能活约 14 天。 |
| leader / leader epoch | leader 是负责一个分区读写的那台 broker；epoch 是它的任期号，每换一任加 1。分区目录里的 `leader-epoch-checkpoint` 记着每一任从哪个 offset 开始写。 |
| topic ID | topic 的唯一编号，存在分区目录的 `partition.metadata` 里。同名的 topic 删掉重建后 ID 不同。 |
| producerId / sequence | 生产者启动时领的编号，以及它给每个分区的消息依次编的序号。broker 用它们识别重试造成的重复。 |
| 幂等 idempotence | 生产者重试时不会写出重复消息。Kafka 3.0 起默认开启。 |
| `.snapshot` | 生产者状态快照：每个生产者写到第几号的表。段滚动和 broker 正常关闭时写，重启时用来快速恢复。 |

## 第 5 课

| 术语 | 解释 |
|---|---|
| `bootstrap.servers` | 客户端先连哪台 broker，用来拿到整个集群的信息。本机程序连 `127.0.0.1:9092`。 |
| serializer / deserializer | 把 key、value 转成字节（生产者），或从字节转回来（消费者）。 |
| 缓冲区 RecordAccumulator | 生产者内存里按分区攒 batch 的地方。`send()` 只把消息放进这里就返回。 |
| 发送线程 Sender | 生产者的后台线程，把攒好的 batch 发给 broker。它是守护线程，JVM 退出时直接跟着没了。 |
| 回调 callback | `send()` 的第二个参数。broker 确认写入（或失败）后才调用，是知道发送结果的唯一办法。 |
| `close()` / `flush()` | 把缓冲区里剩下的消息发完、等确认。`close()` 之后生产者就不能再用了。 |
| `poll()` 循环 | 消费者的主循环：每次 `poll()` 拿一批消息，处理完再拿下一批。自动提交也发生在 `poll()` 里。 |
| `wakeup()` | 唯一能从别的线程调用的消费者方法，让正在 `poll()` 的线程抛 `WakeupException`，用来优雅退出。 |
| LeaveGroup | 消费者正常关闭时发给组协调者的「我走了」，组立刻再均衡。被强杀时发不出来，只能等心跳超时。 |

## 第 6 课

| 术语 | 解释 |
|---|---|
| `linger.ms` | 箱子没装满时最多等多久再发。Kafka 4.x 默认 5 ms，3.x 及更早默认 0。只在流量小、装不满时才起作用。 |
| `compression.type` | 生产者按 batch 整箱压缩的算法（none / gzip / snappy / lz4 / zstd）。broker 原样存，消费者解压。 |
| `max.in.flight.requests.per.connection` | 一条连接上同时在路上（已发出、还没确认）的请求数上限，默认 5。小箱子请求多时，超出的只能排队。 |
| 同步发送 `send().get()` | 发一条就等 broker 确认再发下一条。箱子里只有 1 条，装不满，每条都要等满 linger。 |
| 吞吐 / 延迟 | 吞吐 = 每秒发出多少条；延迟 = 从 `send()` 到 broker 确认用了多久。攒批用延迟换吞吐，但不限速时大箱子两样都更好。 |
| `kafka-producer-perf-test` | Kafka 自带的生产者压测工具，`--throughput -1` 不限速，最后打印一行吞吐和延迟汇总。 |

## 第 7 课

| 术语 | 解释 |
|---|---|
| 副本 replica / 副本数 replication factor | 每个分区存 N 份，放在 N 台不同的 broker 上。这个集群默认 3。 |
| leader / follower | 每个分区的 N 份里只有一份是 leader，读写都找它；其余 follower 不停地从 leader 拉数据照抄。 |
| `Replicas` / 首选 leader | describe 里副本放在哪几台（broker 编号）。排第一的是首选 leader，换出去后约 5 分钟内自动拿回。`Replicas` 停机时不变。 |
| ISR in-sync replicas | 跟得上 leader 的副本名单（含 leader）。停了或卡住超过约 9 秒被移出，追平后加回。leader 只从 ISR 里挑。 |
| `acks` | 生产者配置：broker 什么时候回成功。`0` 不等；`1` leader 写完就回；`all` ISR 全部写完才回（3.0 起默认）。 |
| `min.insync.replicas` | 只对 `acks=all` 生效：ISR 少于它，broker 拒绝写（`NOT_ENOUGH_REPLICAS`）。这个集群默认 2。 |
| `delivery.timeout.ms` | 生产者一条消息从 `send()` 起最多重试多久，到期回调报 `TimeoutException: Expiring N record(s)`。默认 120 秒，`AcksProducer` 设成 30 秒。 |
| 控制器 controller（KRaft） | 管元数据、选 leader、改 ISR 的角色。KRaft 下由 broker 兼任，要过半在线才能工作。 |
| `kafka-leader-election --election-type preferred` | 立刻把各分区的 leader 换回首选 leader，不用等 5 分钟的自动检查。 |

## 第 8 课

| 术语 | 解释 |
|---|---|
| `max.poll.records` | 一次 `poll()` 最多拿几条，默认 500。一批时间 = 条数 × 每条多久。 |
| `CommitFailedException` | 提交书签被拒，常见原因是已经被踢出组。 |
| generation | 消费组的代数。每次再均衡加 1，所以被踢再入组时每轮 +2。 |
| `max.request.size` | 生产者单个请求的大小上限，默认 1 MB。超了在 `send()` 里被拦下，报 `RecordTooLargeException`。 |
| `message.max.bytes` | broker 接受的单批消息大小上限。和 `max.request.size` 是两道关。 |

## 书签实验

| 术语 | 解释 |
|---|---|
| `--dry-run` | 只预览重置结果，不修改书签。 |
| `--execute` | 真正修改书签。消费者运行时会被拒绝。 |
| `NEW-OFFSET` | `--reset-offsets` 输出里的列，是重置后的书签。`--dry-run` 时只是预览值。 |
| `--to-earliest` / `--to-offset` | 把书签移到现存最早一条 / 指定的 offset。只设起点，没有区间写法。 |
| 组状态 `Stable` / `Empty` | `Stable`：有消费者在运行；`Empty`：没有活跃消费者。只有组不活跃时才能重置。 |

## 深度实验：BufferPool

| 术语 | 解释 |
|---|---|
| `buffer.memory` | 生产者存放箱子的内存总量，默认 32 MB。 |
| 槽位 | 从 `buffer.memory` 划出的一块 `batch.size` 大小的内存。箱子占着它，直到 broker 确认才还。 |
| `max.block.ms` | `send()` 在调用线程上最多等多久，管等元数据和等内存，默认 60 秒。 |
| `BufferExhaustedException` | 等内存超过 `max.block.ms`。经回调或 Future 返回，不从 `send()` 抛出。 |
| `kafka-producer-network-thread` | 发送线程，负责把箱子发给 broker、处理确认、调用回调。 |

## 深度实验：箱子超过 broker 上限

| 术语 | 解释 |
|---|---|
| `message.max.bytes` | broker 能接收的单个箱子上限，默认 1048588 字节（约 1 MB）。开压缩时按压缩后算。 |
| `max.message.bytes` | topic 级的同一个上限，优先于 broker 的配置。 |
| `MESSAGE_TOO_LARGE` | 箱子超过上限时 broker 返回的错误，客户端日志里是 WARN `splitting and retrying`。 |
| 拆箱 | 客户端收到 `MESSAGE_TOO_LARGE` 后把箱子拆小重发。3.6.2 按 `batch.size` 拆，太大时拆不小；4.2.1 第二次起减半。 |
| `OUT_OF_ORDER_SEQUENCE_NUMBER` | 开幂等时 broker 发现序列号对不上返回的错误，实验里出现时分区会卡住。 |
