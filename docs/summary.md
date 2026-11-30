# Kafka 入门 1–8 课总复习

整理：2026-10-29，11-02 补第 8 课，11-04 补三轮测试结果和书签实验　范围：第 1–8 课

> **一句话主线**：生产者把消息按 key 放进分区的箱子里，攒够了发给 leader；leader 写进段文件，follower 照抄，ISR 全写完才算 `acks=all` 成功；消息按时间整段删除，和有没有人读无关；消费组分工读分区，「读到哪」只是 broker 上的一个书签数字。**丢消息和重复消息，几乎都出在「书签」和「确认」这两个数字上。**

**怎么用**：先看「一、一条消息的一生」把 8 课串起来；再看「三、跨课速查」，这是最常考、最常踩坑的部分；哪里记不清，点进对应那课的笔记。考前先看「四、易错点」末尾的「还没稳的点」。

| 课 | 主题 | 笔记 |
|---|---|---|
| 1 | 第一条消息：topic、分区、offset | [01](lessons/01-first-message/notes.md) |
| 2 | 消费组与书签 | [02](lessons/02-consumer-groups/notes.md) |
| 3 | key 与顺序、扩分区 | [03](lessons/03-keys-and-ordering/notes.md) |
| 4 | 存在哪、存多久 | [04](lessons/04-storage-and-retention/notes.md) |
| 5 | Java 生产者与消费者 | [05](lessons/05-java-producer-consumer/notes.md) |
| 6 | 攒批：batch.size、linger、压缩 | [06](lessons/06-batching/notes.md) |
| 7 | 副本：leader、ISR、acks | [07](lessons/07-replication/notes.md) |
| 8 | 出错时会怎样：风暴、发送失败 | [08](lessons/08-when-things-go-wrong/notes.md) |

---

## 一、一条消息的一生

| 阶段 | 发生了什么 | 关键配置 / 数字 | 课 |
|---|---|---|---|
| ① 选分区 | 带 key：分区 = hash(key) % 分区数，同 key 同分区；不带 key：粘在一个分区，写满约 16 KB 才换 | 分区数 | 1、3 |
| ② 进箱子 | `send()` 只把消息放进生产者内存里该分区的箱子（缓冲区），立刻返回 | — | 5 |
| ③ 箱子发走 | 装满（`batch.size`）或等够（`linger.ms`），哪个先到就由发送线程发给 leader；整箱压缩 | 16 KB / 4.x 是 5 ms | 6 |
| ④ leader 写盘 | 写进分区目录里的段文件，按 batch 原样存；offset 由 broker 按分区从 0 递增分配 | — | 1、4 |
| ⑤ follower 照抄 | 跟得上的进 ISR；`acks=all` 要 ISR 全写完才回成功 | `acks=all`、`min.insync.replicas=2` | 7 |
| ⑥ 回调 | broker 确认后才调用回调。这是知道成败的唯一办法；退出前要 `close()` / `flush()` | `delivery.timeout.ms` | 5、7 |
| ⑦ 保存 | 段写满 1 GB 或 7 天就滚动；段里最新一条过期才整段删，和读没读无关 | `retention.ms` 7 天 | 4 |
| ⑧ 消费 | 消费组里一个分区只给一个消费者；`poll()` 循环拿一批处理一批 | 消费者数上限 = 分区数 | 2、5 |
| ⑨ 记书签 | 每 5 秒在 `poll()` 里自动提交一次，`close()` 时再提交；书签存在 broker 的 `__consumer_offsets` | 自动提交 5 秒 | 2、3、5 |

---

## 二、每课核心

**第 1 课：第一条消息**
- 分区是只能往末尾追加的日志，offset 是分区内序号，每个分区各自从 0 开始。
- 读消息不删消息，删除只看保留期。
- 不带 key 时用粘性分区：粘在一个分区，写满约 16 KB 才换。想轮流分配要显式指定 `RoundRobinPartitioner`。

**第 2 课：消费组**
- 组内分工、组间独立：一个分区同一时刻只归组里一个消费者；不同组各读一份完整数据。
- 书签按（组, topic, 分区）存在 broker 上，属于整个组，不属于某个消费者。
- 离开组的三种方式：正常退出立刻再均衡；崩溃要等 45 秒；处理太慢超过 5 分钟被踢出组。
- 干活的消费者上限 = 分区数，多出来的空转当热备。

**第 3 课：key 与顺序**
- 只保证分区内有序。同 key 同分区，所以同 key 有序。
- 扩分区会改变 hash 的结果，3 → 4 约 3/4 的 key 换分区，过渡期顺序失效。
- 客户端约 5 分钟才知道分区数变了。新分区没有书签，默认 `latest` 会跳过「被发现之前」写入的消息，LAG 却是 0。
- 书签就是消息 offset，含义是「下一条要读几号」。Kafka 不按内容去重，幂等只防生产者内部重试。

**第 4 课：存在哪、存多久**
- 分区 = 目录，段文件名 = 第一条 offset，段里是一个个 batch。
- 整段删除：最新一条也过期才删，小流量时一条消息最长活约 14 天。
- 删消息不改书签。书签越界（被删了）按 `auto.offset.reset` 跳走。**被跳过的能找回，被删掉的找不回。**

**第 5 课：Java 生产者与消费者**
- `send()` 是异步的，返回 ≠ 成功；不 `close()` 就退出，缓冲区里的消息静默丢失。
- 回调按分区成批回来，顺序 ≠ 发送顺序。
- 消费者正常关闭：提交书签 + LeaveGroup，组立刻知道。被强杀：两样都不做，书签停在最近一次提交，组 45 秒后才发现，重启会重复读（至少一次）。

**第 6 课：攒批**
- 箱子满或等够，哪个先到就发。不限速时 `batch.size` 起作用，小流量时 `linger.ms` 起作用。
- 不限速时箱子越大延迟越低：延迟大部分是排队，小箱子请求多，在途请求有上限（5 个）。
- 第 1 条等 **min(`linger.ms`, 装满时间)**，最后 1 条几乎不等，平均约一半；箱子里只有 1 条时要等满整个 linger。
- `linger.ms` = 0 时匀速发送每箱约 1 条，不等。
- 同步 `send().get()` 让箱子里永远只有 1 条，每条都白等满 linger。

**第 7 课：副本**
- 按分区分 leader，leader 分散在各台；ISR = 跟得上 leader 的副本，不只是活着。
- leader 挂了只从 ISR 挑新 leader。`Replicas` 不变，首选 leader 回来后约 5 分钟拿回 leader。
- `acks=1` 换 leader 时会丢（旧 leader 回来被截掉）；`acks=all` 不丢（没确认的重发）。
- `min.insync.replicas` 只管 `acks=all`：不够就拒绝写，回调只报 `TimeoutException`，原因在 WARN 里。

**第 8 课：出错时会怎样**
- 一批时间（条数 × 每条）超过 `max.poll.interval.ms` 就被踢：提交报 `CommitFailedException`，从旧书签重读，书签不动。
- 心跳正常也会被踢：`session.timeout.ms` 管进程死活，`max.poll.interval.ms` 管主线程按没按时 `poll()`。
- `send()` 的失败只走回调或 Future。消息太大在 `send()` 里当场查出，也不抛异常。

---

## 三、跨课速查

### 1. 消费者从哪开始读（第 1–4 课反复出现）

**规则：书签有效 → 从书签接着读；没有书签，或书签越界 → 看 `auto.offset.reset`（`latest` = 末尾，`earliest` = 现存最早一条）。**

| 场景 | 有书签吗 | 结果 | 课 |
|---|---|---|---|
| 新组 / 不写 `--group` 的控制台消费者 | 没有 | 默认 `latest`，只读启动后新来的 | 1 |
| 老组停机后重启 | 有 | 从书签接着读停机期间的消息 | 2 |
| 新组配 `latest` 启动，一条没读 | 没有 → 约 5 秒后就有 | 位置定到末尾，自动提交把它存成书签 | 实验 |
| 手动重置后配 `latest` 启动 | 有 | 从重置后的书签读，`latest` 不起作用 | 实验 |
| 扩分区后的新分区 | 没有 | `latest` 跳过「被发现之前」写入的，LAG 却是 0 | 3 |
| 停机超过保留期 | 有但越界 | 当作没有：`latest` 跳到末尾，`earliest` 从现存最早一条开始 | 4 |
| 被强杀后重启 | 有但旧 | 从最近一次提交开始，重复读几秒的消息 | 2、5 |

**`auto.offset.reset` 只在没有书签或书签越界时生效。** 一旦有了有效书签，事后再改成 `earliest` 也没用（和生产者停没停无关），只能用 `--reset-offsets` 手动改。

**offset 边界**：末尾 offset 是**下一条要写入的位置**，这条消息还不存在，现存最后一条是「末尾 − 1」。书签也是「下一条要读的位置」，所以 `latest` 把书签移到的就是末尾 offset。

### 2. 会丢消息的场景

| 场景 | 为什么丢 | 能找回吗 | 怎么防 | 课 |
|---|---|---|---|---|
| 扩分区，消费者用 `latest` | 新分区没书签，从被发现那一刻的末尾开始 | **能**（消息还在）：`--reset-offsets --to-earliest` | 消费者配 `earliest` | 3 |
| 消费者停机超过保留期 | 消息被整段删除，书签越界 | **不能** | 保留期 > 最长停机时间；按积压时间告警 | 4 |
| `send()` 后不 `close()` 就退出 | 消息还在内存缓冲区，JVM 退出就没了 | 不能 | 退出前 `close()` / `flush()`；看回调 | 5 |
| `send()` 失败但不挂回调、不看 Future | 失败只走回调或 Future，程序毫无迹象 | 不能 | 挂回调：记日志 + 告警；太大的消息落死信或拆分 | 5、8 |
| `acks=1`，leader 挂了 | follower 没抄就换 leader，旧 leader 回来被截掉 | 不能 | 重要数据用 `acks=all` + `min.insync.replicas=2` | 7 |

**书签实验（配置都一样，差别只在书签）**

topic 里已有 m1–m5，末尾 offset 是 5。详见[实验笔记](deep/00-bookmark-reset/notes.md)。

| 步骤 | 读到几条 | 之后的书签 | LAG | 说明 |
|---|---|---|---|---|
| `bm-a` 配 `latest` 首次启动 | 0 | 5 | 0 | 一条没读也有书签 |
| `bm-a` 改 `earliest` 再启动 | 0 | 5 | 0 | 有书签，配置被忽略 |
| 新组 `bm-b` 配 `earliest` | 5 | 5 | 0 | 没书签，配置生效 |
| `--dry-run` | 不读 | 5 | 0 | 只预览，`NEW-OFFSET` 0 不是真实书签 |
| `--execute` | 不读 | 0 | 5 | 真正改了书签 |
| `bm-a` 配 `latest` 再启动 | 5 | 5 | 0 | 有书签，`latest` 不起作用 |
| 消费者运行时 `--execute` | 不读 | 不变 | 不变 | 报错：`Assignments can only be reset if the group ... is inactive` |

**为什么要先停消费者**：运行中的消费者在内存里记着读取位置，还会继续提交，会把改好的书签覆盖掉，所以 Kafka 直接拒绝。组的状态要从 `Stable` 变成 `Empty` 才能重置。

**扩分区：事后补救 vs 事前预防**

| | 事后补救（数据已经少了） | 事前预防（下次扩分区） |
|---|---|---|
| 书签 | 新分区已有 | 新分区还没有 |
| 改 `earliest` 有用吗 | 没用 | 有用 |
| 步骤 | 停组内消费者 → 对新分区 `--reset-offsets --to-earliest --dry-run` → `--execute` → 重启 | 停生产者 → 等 LAG 0 → 扩分区 → 消费者配 `earliest` 并重启 → 恢复生产者 |
| 注意 | 已读过的消息会重读，消费端要幂等；过了保留期就找不回 | 同时避开了 key 换分区造成的乱序 |

**确认是不是扩分区造成的**：缺口只在新分区。用临时组名从最早位置读新分区，和下游对账：最早那段下游没有、之后都有，就是这个原因。

### 3. 会重复消息的场景

| 场景 | 为什么重复 | 课 |
|---|---|---|
| 一批处理超时被踢（风暴） | 提交失败，从旧书签把同一批反复重读 | 2、6、8 |
| 批量提交、一批超 interval | 这一批提交失败，从最后提交的位置整批重投，下一轮又超时，**位点一次都不前进**，同一批无限重做 | [实验 9](deep/09-assignor-static/notes.md) |
| 消费者被强杀 / 崩溃 | 书签没来得及提交，接手者从旧书签读 | 2、5 |
| 按节拍 / checkpoint 提交时崩溃 | 重放 = 速率 × 距上次提交，最坏一整个间隔（18 s 节拍前杀：约 1.7 万条；Flink 180 s：最多 45–61M） | [实验 10](deep/10-commit-sawtooth/notes.md) |
| 提交被拒后「抓住再提一次」 | 重新入组后重提会成功（broker 不查分区归属），书签被拉回旧位置；接手的人不再提交时一直停在那，下次换主人整段重做（实验里 400 条） | [实验 11](deep/11-commit-848-fetch/notes.md) |
| 848 下积压 + 长批时滚动发布 | 让出分区要等两次 `poll()`，超过 `max.poll.interval.ms` 被 FENCED，分区 lost、不能提交 | 实验 11 |
| 再均衡的那一瞬间 | 交接时少量消息可能被读两次 | 2 |
| 业务代码自己重发、生产者重启后再发 | Kafka 当成新消息；不带 key 时可能落到不同分区 | 3 |
| 生产者内部自动重试 | 开着幂等**不会重复**：broker 按（producerId, 分区, 序号）对号去重（3.0 起默认开）。但幂等会被 `acks=1`、`retries=0`、在途 > 5 **悄悄关掉**，关了就会重复，还会乱序 | 3、4、[实验 6](deep/06-idempotence/notes.md) |
| 回调报失败后业务补发 | 失败的里面有一部分其实已经写进去了，补发拿新序号，幂等认不出 | [实验 6](deep/06-idempotence/notes.md) |

**结论：默认按「至少一次」设计，在消费端用业务唯一 ID 做幂等。**

### 4. 监控看不出来的坑

| 现象 | 真相 | 课 |
|---|---|---|
| LAG = 0，一切正常 | 可能是 `latest` 跳过了新分区的消息，或越界后书签被挪到末尾 | 3、4 |
| LAG = 500 万 | LAG 只是「末尾 − 书签」的减法，中间可能已经删了一部分 | 4 |
| 书签往前跳了，但没人读 | 越界时书签会被直接挪走 | 4 |
| `send()` 没报错 | 不 `close()` 也不看回调，丢了也不知道 | 5 |
| 回调报 `TimeoutException` | 只说超时，真正原因（`NOT_ENOUGH_REPLICAS`、连不上 leader）在 WARN 日志里 | 7 |
| 回调全是成功 | 生产者可能重发过，关幂等时磁盘上有重复、乱序；日志 WARN `retrying` 只说明重发过 | 实验 6 |
| ISR 满员、副本不足告警不响 | 一个慢而没挂的副本在 `acks=all` 下一直算「追平」，却把生产者拖到排队几十秒、约 2 分钟后成片过期；要看生产者排队时间和缓冲区余量 | 实验 7 |
| `request-latency-avg` 只有 1.5 秒 | 有慢副本时它卡在「在途 × 一轮复制」不再涨，真正的等待在生产者内存里排队 | 实验 7 |
| 没有 `consumer poll timeout has expired` 的 WARN | rebalance 超时被 broker 移出的成员不打这条，只在下次提交见 `UNKNOWN_MEMBER_ID from OFFSET_COMMIT`；只数 WARN 会少数 | 实验 8 |
| 组一直在 rebalance、位点却在走 | 「击鼓传花」：一批处理超过 interval，被踢的主人没赶上报到，分区在两对成员间来回换；进度照走，每次超时重复 1 条 | 实验 8 |
| 组一直 Stable、0 次 rebalance，lag 却不降 | 静态成员 + 批量提交、一批超 interval：WARN 照打但不离组，同代拿回分区、整批重做；看组状态的告警不响 | 实验 9 |
| LAG 天天冲到告警线，真实滞后却是 0 | 只按节拍（Flink checkpoint）提交时 LAG 是锯齿，**波峰 = 总速率 × 提交间隔**；扩分区、扩并行度不改；看波谷（比间隔长的窗口最小值） | 实验 10 |
| 重启后 LAG 冲到平时的约 2 倍 | 已提交位点要等新进程的下一个节拍才动，LAG 量的是「距上次提交」；真实滞后几秒就追平了 | 实验 10 |
| 已提交位点突然往回退 | 有人在提交被拒后又重提了旧位点（盲目重提），客户端和 broker 都不拦 | 实验 11 |
| `fetch-latency-avg` 一两百到五百毫秒 | 它包含 broker 等数据的时间；空闲 topic、或设了 `fetch.min.bytes` 时就是等待，不是网络慢 | 实验 11 |

### 5. 关键配置

| 配置 | 默认值 | 管什么 | 课 |
|---|---|---|---|
| `auto.offset.reset` | `latest` | 没书签 / 越界时从哪读。**建议 `earliest`** | 1–4 |
| `enable.auto.commit` / `auto.commit.interval.ms` | true / 5000 | 每 5 秒在 `poll()` 里自动提交书签 | 2、5 |
| `session.timeout.ms` | 45 秒 | 收不到心跳多久判消费者死亡 | 2、5 |
| `max.poll.interval.ms` | 5 分钟 | 两次 `poll()` 间隔超过就被踢出组 | 2、6、8 |
| `max.poll.records` | 500 | 一次 `poll()` 最多拿几条 | 8 |
| `max.request.size` | 1 MB | 生产者单个请求上限，超了在 `send()` 里被拦下 | 8 |
| `metadata.max.age.ms` | 5 分钟 | 客户端多久刷新一次元数据（分区数） | 3 |
| `retention.ms` | 7 天 | 段里最新一条超过它，整段删除 | 4 |
| `segment.bytes` / `segment.ms` | 1 GB / 7 天 | 段多大 / 多久滚动 | 4 |
| `batch.size` | 16 KB | 箱子多大，装满就发 | 1、6 |
| `linger.ms` | 4.x 是 5 ms（3.x 是 0） | 装不满时最多等多久 | 6 |
| `compression.type` | none | 整箱压缩算法 | 6 |
| `max.in.flight.requests.per.connection` | 5 | 一条连接上同时在路上的请求数 | 6 |
| `enable.idempotence` | true（3.0 起） | 生产者重试不写重复 | 3、4 |
| `acks` | `all`（3.0 起） | 什么时候算写成功 | 7 |
| `min.insync.replicas` | 本集群 2 | `acks=all` 时 ISR 至少几个才让写 | 7 |
| `delivery.timeout.ms` | 120 秒 | 一条消息最多重试多久，到期回调报超时 | 7 |

### 6. 要记住的几个时间

| 时间 | 是什么 | 课 |
|---|---|---|
| 5 秒 | 自动提交书签的间隔 | 2、5 |
| 约 9 秒 | 卡住的 broker 被移出 ISR（本集群） | 7 |
| 45 秒 | 消费者崩溃后组才发现 | 2、5 |
| 5 分钟 | 客户端发现分区数变化 / 处理太慢被踢 / 首选 leader 自动回位 | 3、2、7 |
| 7 天 / 约 14 天 | 默认保留期 / 小流量时一条消息最长能活多久 | 4 |

---

## 四、易错点合集（我答错过的）

| 课 | ❌ 当时以为 | ✅ 实际是 |
|---|---|---|
| 1 | 不带 key 时消息轮流落到各分区 | 粘性分区：粘在一个分区写满约 16 KB 才换 |
| 1 | 提交位点后消息就从 broker 删掉 | 删除只看保留期，书签只是一个数字 |
| 2 | 重启后读到停机期间的消息，是因为组里只有一个消费者 | 消费者个数决定读哪些分区；从哪开始只看书签 |
| 3 | 扩分区只有一个 key 换了分区 | 3 → 4 约 3/4 的 key 会换分区 |
| 3 | 被 `latest` 跳过的消息永久找不回 | 消息还在，保留期内能 `--reset-offsets` 补读 |
| 4 | batch 里记着消息有效期 | 只有写入时间，过期由 broker 算 |
| 4 | 越界后 `latest` 从现存最早一条开始 | `latest` 是末尾；从现存最早开始的是 `earliest` |
| 4 | 防丢要把保留期设短 | 方向反了：保留期要比最长停机更长 |
| 6 | 箱子大要等攒满，所以延迟高 | 不限速时几毫秒就满；小箱子请求多、排队，延迟更高 |
| 6 | 每箱 20 条，所以第 1 条等 20 ms | 条数不是时间：第 1 条等 min(linger, 装满时间) |
| 6 | linger 40、20 ms 装满，第 1 条等 40 ms | linger 只是上限，第 20 ms 装满就发，等 20 ms |
| 6 | 每毫秒 2 条、linger 0，每箱 2 条 | 是每 0.5 ms 来 1 条，每箱约 1 条 |
| 6 | 风暴案例 改 linger 0 也降不下来 | 能降：4 秒几乎全是 linger 的等待；同步是放大器，linger 是单价 |
| 7 | ISR 是存活机器名单 | 是跟得上 leader 的名单，卡住也会被移出 |
| 7 | Replicas 停机后会变 / 会恢复 | Replicas 不变，变的只有 Leader 和 Isr |
| 7 | `min.insync=3` 时 `acks=all` 一直等、`acks=1` 会丢 | `acks=all` 明确失败（超时）；`acks=1` 成功，`min.insync` 管不到它 |
| 8 | 被踢后先重新入组，再提交失败 | 提交失败在前，下一次 `poll()` 才入组 |
| 8 | 被踢后读「最新点位」 | 从已提交的旧书签读 |
| 8 | 丢线程池处理就解决了风暴 | 书签可能先于处理完成提交，崩溃会丢，顺序也会乱 |
| 测试 | 扩分区后改 `earliest`、停生产者再重启就能补数 | 书签已存在，配置不起作用，只能手动重置 |
| 测试 | 书签要读完消息才提交 | 自动提交约 5 秒一次，一条没读也可能提交 |
| 实验 | 扩分区后消费者拿到了那 5 条，再跳过 | 那 5 条根本没读，消费者直接把位置定到末尾；5 秒后只是把位置存成书签 |
| 实验 | `--to-earliest` 执行后书签是第 6 条 | 书签移回最早，这里是 0 |
| 实验 | `auto.offset.reset` 只在没有书签时起作用 | 还有书签越界时 |
| 测试 | 保留期 5 天、停机 9 天，只剩最后 1 天 | 剩最近 5 天，前 4 天被删 |
| 测试 | `max.in.flight` 调大能让消费变快 | 这是生产者配置；单分区消费能力 = 1 ÷ 每条耗时 |

### 实测纠正过的说法

这些是讲课或设计时的预设，实测后推翻了。

| 原来的说法 | 实测结果 |
|---|---|
| 异步发送后 `flush()` 还要等一次 linger | `flush()` 让批次立刻发送，不等 linger（linger 2000 时 154 条只要 7–33 ms） |
| linger 0 时每箱约 5 条，是发送线程来不及发 | 主要是 `perf-test` 成簇发送造成的；匀速每 0.5 ms 一条时几乎每箱 1 条 |
| `acks=all` 副本不够时回调收到 `NotEnoughReplicasException` | 回调只收到 `TimeoutException`，`NOT_ENOUGH_REPLICAS` 只在 WARN 重试日志里 |
| 2 MB 消息是被 broker 拒绝 | 被生产者的 `max.request.size` 拦下，在 `send()` 返回前就回调失败 |
| 被 `latest` 跳过的消息「永久丢失」 | 只是这个组跳过了；消息还在，保留期内能重置补读 |

### 还没稳的点（三轮测试后，11-04）

| 测试 | 得分 | 文件 |
|---|---|---|
| 摸底考（18 题） | 73 / 100 | [final-exam.md](exams/final-exam.md) |
| 错题小测（8 题） | 77 / 100 | [final-exam-retest.md](exams/final-exam-retest.md) |
| 短测（4 题） | 72 / 100 | [final-exam-retest2.md](exams/final-exam-retest2.md) |

1. **有书签时改配置没用**：补数只能 `--reset-offsets`。书签不需要读过消息才有，一条没读也会提交。[书签实验](deep/00-bookmark-reset/notes.md)已验证（11-04），这一点已改过来，记得它还在书签越界时起作用。
2. **重置命令只设起点**：没有区间写法，用 `--to-earliest` 或 `--to-offset`，之后消费者一直往后读。完整流程是停组 → `--dry-run` → `--execute` → 重启，消费者运行时重置会被拒绝。
3. **第 1 条等多久**：min(`linger.ms`, 装满时间)。
4. **边界**：能读的最后一条是「末尾 − 1」；能读条数 = 末尾 − 最早。
5. **保留期**：留下的是最近的数据，被删天数 + 还在天数 = 停机天数。
6. **分区数要留余量**：主要因为分区数一变，同一 key 可能换分区，顺序会乱；不只是会跳过消息。
7. **计算**：一批时间 = 条数 × 每条耗时，1000 ms = 1 s。做完用单位和倍数验算一遍。
8. **粘性分区（实验 3 自测，11-09）**：1 倍还是 2 倍是看 B 会不会被 sender 早早带走，不是因为「箱子装不满」；每条变大时字节和段数**不变**（自测时答成了变大、变小）；长段是随机又选到同一分区造成的，所以看中位数。实验 3 里又出现了 3 次计算失误（除数抄错、65 536 ÷ 323 算成 20、KB 写成字节），反向验算都能发现。
9. **大消息（实验 4，11-09）**：`batch.size` 不是单条上限（答成了「95 KB 会被拒」）；箱子里放整条要**往下取整**（256 KB 放 95 KB 答成 3 条）；「平均等半个 linger」只对靠 linger 发走的箱子成立，先判断箱子是先满还是先到 linger；**下一条放不下才算满**（选了「马上满」）；两次把**消息间隔当成等待时间**；超限错误**走回调**，不是 `send()` 抛出。11-10 自测时第 2、3 题又在「箱子什么时候发走」上答错（平均答成 50 ms，应为 75 ms；不知道等待为什么跟着速率变），第 4 题以为 `catch` 里会有日志——没挂回调就**什么都看不到**，只有 `record-error-rate` 会涨。
10. **压缩（实验 5，11-10）**：压缩比不和每箱条数成正比，**有天花板**（只看了分子，没看分母）；开了压缩 `batch.size` 比的是**估算的压缩后大小**，每箱条数是**锯齿**不是稳定；压缩 CPU 在 **`send()` 调用线程**；**级别不能跨算法比**（用了「gzip 级别 6」）；zstd 级别 9 比 3 的 CPU 是约 3.5 倍，不是「多一点」；3.6.2 写级别不生效、只有 **INFO**（答成了生效、WARN）。两个通病：理由在几个选项下都成立；自己前面写过的事实没用上。
11. **幂等（实验 6，11-19）**：关幂等时两个号都是 -1（答成了开幂等的样子）；producerId 每次启动都是新号（前后说法矛盾）；回执超时重发后回调是**成功**不是失败；过期时每条**必回调一次**，所以**失败 ≥ 缺**；broker 回 `OUT_OF_ORDER_SEQUENCE_NUMBER` ≠ 回调失败（生产者会重发）；关幂等时**整箱倒序**重发、箱内不动（答成箱内倒）；**在途 1 只治乱序、不治重复**；幂等被冲突配置**悄悄关**、只打 INFO，没明说不会报错（自测答成会报错）。通病：前后自相矛盾；只写结论不写理由。

12. **acks 与慢副本（实验 7，11-20）**：预测、讲评、自测都由 Claude 代答，**掌握程度没检验过**。过几天把 [review.md](deep/review.md) 第 24–29 题自己答一遍，重点：ISR 看「追平」不看「慢」；有慢副本时每秒确认 ≈ 每请求条数 ÷ 一轮复制，在途数没用；`acks=1` 下 HW 卡住拖消费者。

13. **poll 超时与风暴（实验 8，11-21）**：预测、讲评、自测都由 Claude 代答，**掌握程度没检验过**。过几天把 [review.md](deep/review.md) 第 30–35 题自己答一遍，重点：poll 超时是消费者自己的心跳线程离组，只重做手上那 1 条；击鼓传花为什么停不下来；换退避方式救不了，只有一批 < interval。

14. **分配器与静态成员（实验 9，11-24）**：预测、讲评、自测都由 Claude 代答，**掌握程度没检验过**。过几天把 [review.md](deep/review.md) 第 36–41 题自己答一遍，重点：静态成员 session 内重启为什么 0 次 rebalance、代价是什么；超过 session / 换名字 / 撞名各怎样；cooperative 积压时为什么被搬分区停得最久；批量提交一批超 interval 时位点不动、组却 Stable。

15. **位点锯齿（实验 10，11-25）**：预测、讲评、自测都由 Claude 代答，**掌握程度没检验过**。过几天把 [review.md](deep/review.md) 第 42–47 题自己答一遍，重点：工具 LAG 和真实滞后差在哪；波峰 = 总速率 × 间隔，为什么扩分区、扩成员不改；崩溃重放多少；重启后 LAG 为什么冲到约 2 倍。

16. **提交被拒、848、fetch（实验 11，11-29）**：预测、讲评、自测都由 Claude 代答，**掌握程度没检验过**。过几天把 [review.md](deep/review.md) 第 48–55 题自己答一遍，重点：盲目重提为什么能成功；848 每次换手在等什么；积压 + 长批时 848 为什么会 FENCED；`max.poll.records` 和 `fetch.min.bytes` 各省什么。

已经掌握：分区数 = 峰值 ÷ 单分区能力、多余消费者空转、整批时间的算法、幂等的范围、补数的副作用、扩分区的预防顺序。

---

## 五、深度实验结论

> 跨实验的提炼版（总览、主线、易错点、自测题）在 [deep/review.md](deep/review.md)，复习先看那份。

### BufferPool：生产者的内存为什么会卡住（[实验 1](deep/01-bufferpool/notes.md)）

- `send()` 只有网络发送是异步的。申请内存、放进箱子都在**调用线程**上同步执行。
- 每个新箱子占走一整块 `batch.size`，要等 broker 确认才还。所以槽位数 = `buffer.memory` ÷ `batch.size`，和箱子实际装了多少无关。
- **只有「要开新箱子，却没有空槽位」时 `send()` 才会卡**，最多等 `max.block.ms`。它是上限，不能除以槽位数；实际等多久看下一次确认什么时候到。
- 超过 `max.block.ms` 不会从 `send()` 抛出来：`BufferExhaustedException` 走回调，不挂回调就看不见。
- broker 变慢时，上一个请求没写完，下一个不能发（`InFlightRequests.canSendMore`）。箱子走不了就一直装，`linger.ms` 管不住，实测长到 64 MB。
- 内存余量用「进 − 出」推：实验里净减少约 5.5 MB/s，128 MB 约 23 秒用完。

| | 64 MB，等 10 秒 | 256 KB，等 10 秒 | 64 MB，等 100 ms |
|---|---|---|---|
| 槽位 | 2 个 | 512 个 | 2 个 |
| 业务线程 | 卡几秒（实测 6.4 秒） | 不卡（内存够用时） | 卡 100 ms，然后失败 |
| 消息 | 不丢，延迟高 | 不丢，延迟高 | 部分失败（实测 113 条） |

**broker 变慢时消息总要排队（ack p99 都约 20 秒），配置决定的只是谁来承担：业务线程、内存，还是直接失败。**

课后讲评补充：

- 同样 128 MB，`big` 第一次卡住时只存了 25.6 MB，`small` 存到约 112 MB 还没卡。差别在没装满的货位是不是在浪费。
- 不挂回调时，默认日志里也看不到失败（客户端只记 DEBUG）。外部线索是指标 `buffer-exhausted-total`；Spring Kafka 默认还会打 ERROR 日志。
- 发送线程池的队列也会满。无界队列涨内存；有界 + 丢弃是静默丢数，**消息没进 `send()`，Kafka 的回调和失败指标都看不到**；调用方执行会卡回业务线程。
- 线程池的顺序是核心线程 → 队列 → 加线程到 max → 拒绝。队列大时，短暂抖动先表现为变慢，持续较久才丢。
- 高吞吐配置的顺序：`linger.ms` 定延迟 → `batch.size` 取平时一箱的 2–5 倍 → `buffer.memory` = 压缩后速率 × 要扛的抖动秒数 → 验算槽位 → `max.block.ms` 看能不能丢和线程模型。详见[实验 1 的「连回生产」](deep/01-bufferpool/notes.md)。

### 箱子超过 broker 上限（[实验 2](deep/02-batch-too-large/notes.md)）

- `message.max.bytes`（默认约 1 MB）限制的是**一个箱子**，开压缩时按压缩后算，topic 可用 `max.message.bytes` 覆盖。
- 平时 linger 限制箱子大小，**停顿和补发时只有 `batch.size` 能限制**。所以 `batch.size` 要低于上限。
- 拆箱规则：3.6.2 一直按 `batch.size` 拆，64 MB 时拆不小，一直被拒到 120 秒过期；4.2.1 第二次拆开始减半，能收敛。
- 丢失量看箱子大小，不是比例：分区卡住后粘性分区还会写满 `batch.size` 才换，丢约一个 64 MB 箱子（约 3.6 万条）。
- 64 MB 是上限，不是箱子实际大小：被拒的箱子实测约 1.4 MB。`batch.size` 高于上限只是具备条件，还要有一次停顿。
- 不挂回调时，超限在默认日志里有大量 WARN（搜 `MESSAGE_TOO_LARGE`、`splitting and retrying`），内存等待超时则没有；但两者最后丢了多少，都只有回调知道。
- 64 MB 配置下同样的运行结局不稳定，一次的数字不能当结论。正确方案是 `batch.size` 低于上限、幂等继续开，不是关幂等。

### 不带 key 时在一个分区上停多久（[实验 3](deep/03-sticky-partitioner/notes.md)）

- 不带 key 时按**字节计数器**换分区：累计 ≥ `batch.size` 且队列里的箱子都满了（或队列已空）才换，硬上限 2 倍。**箱子发走时计数器不清零**，所以一段可以有很多箱（64 MB 时约 203 箱）。
- **1 倍还是 2 倍，看 sender 有没有空**：越过门槛的那条会进一个新箱子 B。sender 有空时 B 装一两条就被带走，队列一空就换，约 1 倍（`small` 140 条 = 138 + 2）；sender 忙不过来时 B 装到满才换，正好 2 满箱（`flat-out` 276 条）。
- 换分区只看字节：每条大 10 倍，条数约 1/10，**字节和段数不变**。
- 换到哪是随机的，可能又选到同一分区，两段会被数成一段 → 看中位数，不看平均数。
- 64 MB、6.3 MB/s：每段约 10 秒，60 秒只碰到 10 个分区中的 3 个。21 秒的情况是连续两次随机选中同一分区，不是 2 倍规则。**段越少越不均匀**，这就是 Flink 消费倾斜的来源之一。
- 估算三步：字节 → 条数（按整条取整）→ 时间，最后**反向验算**（总量 ÷ 速率）。这次三处算错都能靠反向验算发现。

### 一条消息比箱子大、比上限大会怎样（[实验 4](deep/04-large-records/notes.md)）

- `batch.size` **不是单条上限**：比它大的消息单独装一箱，箱子按这条的大小开，不报错。
- 单条上限有两道：生产者的 `max.request.size`（默认 1048576），看**压缩前的一条**；broker 的 topic `max.message.bytes`（默认 1048588），看**压缩后的一整箱**。开了 zstd，压缩前 2 MB 会被生产者拦下，哪怕压缩后只有 0.23 MB。
- **下一条放不下，箱子才算满**，最晚等到 linger；单独一箱的大消息也一样。每条等约 min(下一条的间隔, `linger.ms`)：95 KB、每秒 20 条等 55 ms，每秒 2 条等 485 ms。靠 linger 发走的箱子平均等约半个 linger。
- 超限的 `RecordTooLargeException` **走回调，`send()` 不抛**（4.2.1、3.6.2 实测），和 `BufferExhaustedException` 一样。只有 `try/catch` 包 `send()` 的代码会静默丢数。
- 生产者拦下和 broker 拒收是同一个类名，**看原文**：`max.request.size configuration` 与 `the server will accept`。单条的箱子拆不开，不重试，不打 WARN。

### 压缩是整箱压（[实验 5](deep/05-compression/notes.md)）

合成数据，压缩比只看方向（压缩前 ÷ 压缩后）。

- **整箱压，有天花板**：第 1 条把字段名写一遍（起步价），之后每条只写独有的内容。zstd 每箱 1 / 11 / 201 条 → 2.8 / 5.5 / 6.3 倍，天花板约 6.3。几十条以上再攒也没用。
- **`batch.size` 比的是估算的压缩后大小**：估计值从 1.0 起步，每箱只降 0.005，估过头一次涨至少 0.05。16 KB 的箱子开头 8 条，约 160 箱后在 35~46 之间锯齿，磁盘上永远装不满 `batch.size`。3.6.2 和 4.2.1 一样。
- **压缩 CPU 主要在 `send()` 调用线程**。4 万条多花：zstd-3 约 514 ms，zstd-9 约 1830 ms，gzip 约 2223 ms。
- **调级别不划算**：zstd 级别 9 比 3 压缩比只高 14%，压缩 CPU 约 3.5 倍。级别不能跨算法比。
- **没生效的配置痕迹很轻**：3.6.2 写 `compression.zstd.level` 只有一条 INFO；topic `compression.type=gzip` 时 broker 把 zstd 重压成 gzip。

### 重发会不会重复、乱序（[实验 6](deep/06-idempotence/notes.md)）

- **两个号**：开幂等时生产者启动要一个寄件人编号（producerId，每次启动都是新号），每条带按「寄件人 + 分区」数的流水号；关幂等时都是 -1。
- **broker 对号**：下一号写；最近 5 箱里收过的不写、回成功带原 offset；跳号回 `OUT_OF_ORDER_SEQUENCE_NUMBER`，生产者重发。账本只记 5 箱，所以幂等要求在途 ≤ 5。
- **关幂等时**：回执超时 → 路上几箱都写了，断开后整箱倒着再写一遍 → 重复（单节点 30 条、3 节点 408 条）；被退回 → 整箱倒序重发 → 乱序（259 条）。回调全是成功，WARN 日志开不开幂等都一样。在途 1 乱序 0、重复 58。开幂等全是 0。
- **回调**：每条恰好一次；过期时失败 ≥ 缺（315 对 286）。业务补发、进程重启后重发，幂等都认不出。
- **幂等是软默认**：没明说时，`acks=1`、`retries=0` 让它悄悄关（INFO），在途 > 5 在 4.2.1 报错、3.6.2 悄悄关（WARN）；明说了就启动报错。被关时 `ProducerConfig values` 显示 `enable.idempotence = false`，也是 INFO。

### acks 的代价、慢副本拖慢了谁（[实验 7](deep/07-acks/notes.md)）

- **平时**：`acks=0/1/all` p50 3.3 / 4.6 / 6.1 ms，每秒条数一样；`acks=all` 只多一轮复制（follower 的 fetch 挂在 leader 那里等数据）。`acks=0` 的「成功」只表示离开了生产者。
- **`acks=all` 等 ISR 里最慢的那个**：慢副本因为 leader 只能以它的速度收数据，一直算追平、不被移出，副本不足告警不响，代价全推给生产者排队。慢 300 ms：每秒只确认 139 条（41 条 ÷ 0.3 秒），4 万条只确认 17266，第 125–130 秒才出现第一个失败，然后成片过期。
- **上限 ≈ 每请求条数 ÷ 一轮复制**（broker 同连接串行）：在途 1 和 5 吞吐几乎一样；`batch.size` 才是杠杆（慢 30 ms 时 p50 5.8 s → 180 ms，每请求 63 条）。慢 300 ms 时 256 KB 也救不了，推测是 follower 64 KB 接收缓冲区卡住复制带宽（未验证）。
- **`acks=1`**：生产者不受影响；慢副本约 1 秒后就追不平，第 42 秒移出（30 秒 + 检查间隔），移出前 HW 卡住，消费者读不到新消息。
- **怎么发现**：生产者 `record-queue-time-avg`、`buffer-available-bytes` 前几秒就异常；`request-latency-avg` 卡在「在途 × 一轮」会低估；只看回调要晚两分钟。

### poll 超时与 rebalance 风暴（[实验 8](deep/08-poll-storm/notes.md)）

- **poll 超时**：一批处理超过 `max.poll.interval.ms`，主人自己的心跳线程打 WARN、主动离组；手上那条提交 `CommitFailedException`、被别人重做（每次重复 1 条）。之前的提交都算数，`PreparingRebalance` 期间提交照样成功，**进度一直往前走**。
- **击鼓传花**：被踢的主人没赶上报到，这一代以 4 人完成；它晚到的报到挑起下一次 rebalance，新主人正忙、等满一个 interval 超时时又没赶上。分区在两对成员间来回换，组 70%–95% 时间不在 Stable，直到积压降到一批 < interval。
- **进入**：起跑错开（9 次锁 8 次）、2.8 的 5 s 睡眠退避（3/3）；退避短时是几十毫秒的赛跑。**锁住后 sleep / pause / 不重试都解不开**；只有 `max.poll.records` 小到一批 < interval（6/6 不超时）。
- **吞吐几乎不受影响**（600 条：锁 124 s、没锁 134 s、不超时 123 s）；风暴撑多久看积压。
- **三种离组**：poll 超时（客户端 30 s，有 WARN）、心跳停（broker 45 s，解冻后 `UNKNOWN_MEMBER_ID`）、rebalance 超时（broker 移出没报到的忙成员，没有 WARN）。
- **生产**：批量消费服务 现在 200 条 × 600 s，每条要 < 3 s；事故时 4 s 一条（2 次同步发送 × linger 2 s）。现在的 linger 和每条耗时待核对。

### 分配器与静态成员：滚动发布谁停、停多久（[实验 9](deep/09-assignor-static/notes.md)）

- **range 按名字切块**：4 成员 6 分区是 2/2/1/1，a-1、a-2 拿 p0–p3，重启 a 停 4 个分区。eager 每次 rebalance 所有人先交出全部分区，没重启的那台也被打断、被换分区（平稳时停不到 1 s）。
- **静态成员 session 内重启 0 次 rebalance**：generation 不变，另一台不受影响，重启那台的分区停「停机 + 启动报到」（停机 3 s 时 5–9 s），积压时也一样，不受批大小影响。
- **静态成员的边界**：停机超过 session → 白等一个 session 再两次 rebalance，另一台也停；重启后换名字 → 组卡到旧名字过期，一度 6 人，两台都停；同名再起一个 → 新的顶替、旧的 fenced，不 rebalance。
- **cooperative**：没搬的分区不停，但被搬的分区回来要两轮 rebalance，**积压时每轮都等别人做完一批**，48–64 s，比 range（5–6 s）久得多。已用静态成员就别换。
- **批量提交 + 一批超 interval**：提交位点一次都不前进、整批重做。动态成员组变 Empty；**静态成员组一直 Stable、0 次 rebalance**，只看组状态发现不了。3.6.2 一样。
- **生产**：批量消费服务 固定主机、重启 < 120 s，正常发布不 rebalance（证实）；最大风险是每条 > 3 s 时一批超 600 s。11-28 核过：每批约 2 s（max 2.9 s，离 600 s 约 200 倍）；三次发布 generation 不变、每次停 23–28 s；topic 是 3 分区（不是 6，控制台证实），一个成员空闲，两台负载约 2:1，平时没有积压；`shutdownTimeout` 10 s 够。

### 位点锯齿：积压告警为什么没积压也天天报（[实验 10](deep/10-commit-sawtooth/notes.md)）

- **工具 LAG = 日志末尾 − 已提交位点**，不是还没读的量。只按节拍提交时它是锯齿，**波峰 = 总生产速率 × 提交间隔**（1000 条/s × 18 s → 1.75–1.80 万），真实滞后全程接近 0。自动提交 5 s → 约 5000；每批提交没有锯齿。
- **扩分区、扩成员不改幅度**（12 分区、4 成员统一节拍都还是 1.8 万），只是单分区变小。Flink 全局 checkpoint 等于统一节拍。
- **崩溃重放 = 速率 × 距上次提交**：节拍前 1 s `kill -9` 重放约 1.7 万；自动提交后 0.3 s 被杀只重放约 400。
- **重启后 LAG 冲到约 2 倍波峰**（3.6 万）：已提交位点要等新进程的下一个节拍才动；真实滞后 7–8 s 就追平了。
- **判断真积压看波谷**：取比提交间隔长的窗口最小值。
- **生产**：某 Flink 作业 峰时 33.7 万 × 180 s ≈ 61M > 阈值 50M，必报；扩并行度、扩分区没用；改看 5 分钟 Min。failover 后可能到约 2 倍波峰（推论，没核）。

### 提交被拒、新版 rebalance 协议、fetch 参数（[实验 11](deep/11-commit-848-fetch/notes.md)）

- **迟到提交两种协议都拒**（classic 客户端自己拒；848 broker 回 `UNKNOWN_MEMBER_ID`）。但**重新入组后盲目重提两种都收**：broker 只查身份和 generation / epoch，不查分区归属，书签 600 → 200。批量消费服务「跳过、靠重投」是对的；要补提先查 `assignment()`。
- **848 的心跳、session 由 broker 定**（≥ 5 s / 45 s），客户端配这三个会 `ConfigException`；死成员 41–47 s 才被发现。
- **848 没有全组停顿，但每次换手要等心跳和原主人的下一次 `poll()`**：风暴不锁，但超时、重复照旧，还更慢（155–162 s 对 124 s）；平稳滚动和 classic 差不多。
- **积压 + 长批（20 s / interval 60 s）时 848 最糟**：让出要两次 `poll()`，进入 RECONCILING 60 s 还没到目标就 FENCED，组 66–122 s 才稳（classic 3–6 s）。升级前批耗时要远小于 interval 的一半。
- **`max.poll.records` 不改 fetch 次数**（500 / 5 都是 25 次）；`fetch.min.bytes` 64 KB 在 5000 条/s 下少 2/3 请求、p99 翻 2–4 倍，10 条/s 下只是把延迟拉到约 260 ms。`fetch-latency-avg` 包含等待，不是网络延迟。


---

## 六、回到你的生产问题

**rebalance 风暴案例（第 2、6 课）**

- 机制：每条消息串行同步发送 2 次，每次等满 linger 约 2 秒 → 每条约 4 秒 → 一批 77 条约 308 秒，超过 `max.poll.interval.ms` 的 300 秒 → 被踢出组 → 书签没提交，这批重处理 → 再被踢，循环往复。
- **同步发送是放大器（按条数相乘），linger 是被放大的单价**，缺一个都不出事。治标是 linger 改 0；根治是别逐条 `send().get()`，改成异步发一批再 `flush()`。
- 另一个问题：topic 只有 2 个分区，组里却有 6 个成员，4 个一直空转。并发数要和分区数对齐。

**某 Flink 作业 积压告警（实验 10）**

- 机制：Flink 只在 checkpoint（180 s）成功后提交位点，`MessageAccumulation` 是锯齿，波峰 ≈ 速率 × 180 s，峰时约 61M，超过 50M 阈值，真实滞后为 0 也报。
- 扩并行度、扩分区不改幅度。告警改看比 180 s 长的窗口最小值（5 分钟 Min）；缩 checkpoint 有 flush 代价、单靠它不够。

**某发送服务「send() 失败无感知」（第 8 课）**

- 机制：`send()` 的 Future 被丢掉，也没有回调，失败完全看不到。第 8 课里 2 MB 的 msg-2 就这样消失了，程序还显示正常结束。
- 最少要加回调：失败时记日志（带 key、异常）并计数告警。不用 `get()`，否则变回同步发送。消息太大重试没用，要落死信或拆分。

---

## 七、命令速查

| 想做什么 | 命令 | 课 |
|---|---|---|
| 建 / 看 / 扩 topic | `bin/k kafka-topics --create --topic <t> --partitions 3`；`--describe --topic <t>`；`--alter --topic <t> --partitions 4` | 1、3 |
| 发消息（带 key） | `printf 'k:v\n' \| bin/k kafka-console-producer --topic <t> --reader-property parse.key=true --reader-property key.separator=:` | 3 |
| 读消息（显示 key/分区/offset） | `bin/k kafka-console-consumer --topic <t> [--group <g>] [--from-beginning] --formatter-property print.key=true --formatter-property print.partition=true --formatter-property print.offset=true` | 1–3 |
| 组的书签、LAG、成员 | `bin/k kafka-consumer-groups --describe --group <g> [--members --verbose]` | 2 |
| 改书签（先停组内消费者） | `bin/k kafka-consumer-groups --reset-offsets --group <g> --topic <t>[:分区] --to-earliest --dry-run`，确认后换成 `--execute` | 3、4 |
| 最早 / 末尾 offset | `bin/k kafka-get-offsets --topic <t> [--time earliest]` | 1、4 |
| 看 topic 配置 | `bin/k kafka-configs --describe --topic <t> --all` | 4 |
| 看段文件 | `bin/k kafka-dump-log --files /var/lib/kafka/data/<t>-0/00000000000000000000.log --print-data-log` | 4、6 |
| 看原始书签 | `bin/k kafka-console-consumer --topic __consumer_offsets --formatter org.apache.kafka.tools.consumer.OffsetsMessageFormatter --from-beginning` | 2、3 |
| 生产者压测 | `bin/k kafka-producer-perf-test --topic <t> --num-records 20000 --record-size 1000 --throughput -1 --command-property batch.size=262144 linger.ms=5` | 6 |
| 把 leader 换回首选 | `bin/k kafka-leader-election --election-type preferred --all-topic-partitions` | 7 |
| 跑课程 Java 程序 | `bin/learn MyProducer / MyConsumer / SyncProducer / AcksProducer / SlowConsumer / SilentProducer ...` | 5–8 |
