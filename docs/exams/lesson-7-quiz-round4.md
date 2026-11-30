# 第 7 课 理解检查第 4 轮

出题：2026-10-30　范围：副本、ISR、选主、截断、acks、min.insync、排查

**作答方式**：在每题的「你的回答」下面直接写，写完告诉我，我在这个文件里逐题讲评。不用查笔记，写你自己的理解；答错正好知道要补哪里。

---

## 第 1 题：读 describe

```
Topic: pay   ReplicationFactor: 3   Configs: min.insync.replicas=2
  Partition: 0   Leader: 3      Replicas: 1,2,3   Isr: 3
  Partition: 1   Leader: 2      Replicas: 2,3,1   Isr: 2,3
  Partition: 2   Leader: none   Replicas: 1,3,2   Isr: 1
```

(a) 哪台 broker 现在有问题？各分区分别是什么状态？
(b) 生产者用 `acks=all` 往 3 个分区各发 1 条，哪个能成功、哪个失败？失败的回调里看到的异常是什么，WARN 里大概是什么？
(c) 分区 2 的 `Isr: 1` 里明明有 1，为什么 `Leader: none`？

### 你的回答
(a)哪台 broker 现在有问题？各分区分别是什么状态？
  broker-1 broker-2现在就有问题
  各分区分别是什么状态 
  分区0 broker-1与broker-2不可用
  分区1 broker-1不可用
  分区2 无Leader 不可用 所有消息写入失败
(b)生产者用 `acks=all` 往 3 个分区各发 1 条,哪个能成功、哪个失败？失败的回调里看到的异常是什么，WARN 里大概是什么？
  Partition: 0 失败 没有足够的副本节点
  Partition: 1 成功 
  Partition: 2 失败  写入失败  node not aviliabe

(c)因为broker-1这个节点已经挂了

 


### 讲评

**总评**：(b) 基本对，(a)(c) 各对一半。关键是**分清「挂了」和「掉队」**：kafka-1 挂了，kafka-2 没挂，只是在部分分区上掉队了。

**(a) ⚠️ 只有 kafka-1 挂了；kafka-2 活着，只是在分区 0、2 上掉队**

怎么从 describe 里看出来：

- **kafka-1 挂了**：它不是任何分区的 leader（连分区 0、2 的首选 leader 都是它，现在都不是）；分区 2 只能选它却 `Leader: none`。
- **kafka-2 活着**：它是分区 1 的 leader，也在分区 1 的 ISR 里。挂了的 broker 不可能当 leader。
- 它不在分区 0、2 的 ISR 里，说明在这两个分区上**抄得跟不上**（掉队），不是挂了。

| 分区 | 状态 | 读 | `acks=all` 写 |
|---|---|---|---|
| 0 | leader 是 3（首选 1 挂了，已换主）；ISR 只剩 3，少于 `min.insync=2` | ✅ 能读 | ❌ 拒绝 |
| 1 | leader 是 2（就是首选）；ISR 2,3，只缺挂掉的 1 | ✅ | ✅ |
| 2 | **没有 leader，分区离线** | ❌ 读也不行 | ❌ |

你写的「分区 2 所有消息写入失败」✅，补一句：**读也读不了**，没有 leader 就没人服务这个分区。

**(b) ✅ 成败判断全对，补全两处**

| 分区 | 结果 | WARN 里 | 回调里 |
|---|---|---|---|
| 0 | 失败 ✅ | `NOT_ENOUGH_REPLICAS` ✅（每次重试刷一行） | `TimeoutException: Expiring 1 record(s) for pay-0 …`（默认 120 秒后） |
| 1 | 成功 ✅ | — | 成功 |
| 2 | 失败 ✅ | `LEADER_NOT_AVAILABLE` 一类，生产者不停地请求元数据，等这个分区出现 leader（你写的 node not available 方向对） | 同样是 `TimeoutException` |

**两种失败，回调里的异常一模一样，都是 `TimeoutException`**，区别只在 WARN 里。这正是「排查要看 WARN」的又一个例子。

**(c) ⚠️ 「kafka-1 挂了」✅，但没解释为什么 ISR 里还留着它**

- **ISR 不会被缩成空的。** 最后一个成员挂了，Kafka 也把它留在 ISR 里，意思是「数据最全、有资格当 leader 的只剩它」。
- kafka-2、3 早就掉队，不在 ISR 里，**没有资格**当 leader（不然会丢已确认的消息，就是第 5 题要考的选主原则）。
- 唯一有资格的 kafka-1 又挂了，于是 `Leader: none`，分区离线，**一直等到 kafka-1 回来**。

**一句话：`Isr: 1` + `Leader: none` = 唯一有资格的副本挂了，Kafka 宁可让分区停摆，也不让掉队的副本上任。**

**这题要记住的 3 点**

1. 判断 broker 挂没挂，看它**还是不是任何分区的 leader**。不在某个分区的 ISR 里，只能说明它在那个分区上掉队。
2. ISR 少于 `min.insync` 和分区没有 leader，在回调里**都是 `TimeoutException`**，要看 WARN 才分得清。
3. ISR 最后一个成员挂了，它仍然留在 ISR 里，分区等它回来，不会选掉队的。

---

## 第 2 题：acks=all 到底等谁

副本 3、`min.insync.replicas=2`、`acks=all`，ISR 是 1,2,3（3 台都正常）。kafka-3 磁盘突然变慢，抄得很慢，但还没被移出 ISR。

(a) 这时生产者每条消息要等哪几台写完才收到成功？会不会变慢？
产者每条消息要等 1 2 3都写完才会收到成功 会随着kafka-3 磁盘突然变慢而变慢 
(b) kafka-3 被移出 ISR 之后呢？
消息写入速度恢复正常
(c) 有人说「`min.insync=2`，所以 `acks=all` 只要 2 台写完就回成功」，对吗？
不对 acks=all 需要所有节点都确认完成 才返回成功 min.insync=2只是说明消息还能往里
### 你的回答




### 讲评

**总评**：✅ 3 问全对。上一轮的易错点「`acks=all` 只要凑够 `min.insync` 个」这次答对了。只有一处措辞要更准确，另外补一个时间点。

**(a) ✅ 等 1、2、3 全部写完，会变慢**

- `acks=all` 等的是**当时 ISR 里的所有副本**。kafka-3 还在 ISR 里，所以每条都要等它，最慢的那台决定速度。
- 补一个时间点：kafka-3 不会一慢就被移出。leader 要等它**持续跟不上一段时间**（`replica.lag.time.max.ms`，默认 30 秒）才把它移出 ISR。这段时间里，生产者的延迟会明显升高，这是线上「写入延迟突刺」的常见原因之一。

**(b) ✅ 恢复正常**

- 移出后 ISR 是 1、2，`acks=all` 只等这两台，速度恢复。
- 2 ≥ `min.insync=2`，照常能写，每条确认过的消息仍然至少有 2 份。
- kafka-3 之后慢慢追，追平了会自动加回 ISR，到那时又变成等 3 台。

**(c) ✅ 不对**

措辞要准确一点：不是「所有节点」，是「**ISR 里的所有副本**」。区别正好就是 (b)：kafka-3 被移出 ISR 后，虽然它还是副本，`acks=all` 也不再等它。

| | 管什么 |
|---|---|
| `acks=all` | 等 **ISR 里所有副本**写完才回成功 |
| `min.insync.replicas` | ISR **至少几个**才允许写，不够就拒绝 |

**一句话：`acks=all` 等 ISR 全员，`min.insync` 只是 ISR 人数的下限。慢副本会拖慢写入，直到它被移出 ISR。**

---

## 第 3 题：时间线推演（acks=1）

`acks=1`，副本在 kafka-1、kafka-2，leader 是 kafka-1，ISR 1,2，`min.insync.replicas=1`。

| 时刻 | 事件 |
|---|---|
| T1 | kafka-1 收到并写入 offset 300–304，回了成功；kafka-2 抄到了 302 |
| T2 | kafka-1 断网（进程还在，但谁都连不上它） |
| T3 | kafka-2 当选新 leader，写入 2 条新消息 |
| T4 | kafka-1 网络恢复 |

(a) T3 的 2 条新消息占哪几个 offset？
(b) T4 之后 kafka-1 上的 303、304 会怎样？最后两台的 303、304 分别是什么内容？
(c) 一共丢了几条？生产者知道吗？
(d) 同样的时间线，换成 `acks=all`，T1 时生产者收到了几条成功？最后丢了几条？

### 你的回答
a kafka-2 2条新消息占 303–304
b T4 之后 kafka-1 上的 303、304 会被删掉 副本同步成kafka-2新写入的2条新消息
c 一共丢了2条 生产者不知道 因为acks=1 代表leader节点写入成功就返回成功
d 同样的时间线，换成 `acks=all`，T1 时生产者不会收到成功 因为kafka-2还没跟上leader kafka-1
最后丢了2条消息 丢到的消息是kafka-1 写入的302–304



### 讲评

**总评**：(a)(b)(c) ✅ 全对，`acks=1` 的时间线已经推得很熟。(d) ❌ 丢失条数错了：**`acks=all` 一条都不丢**。这题正好对比出 `acks=1` 和 `acks=all` 的根本区别。

**(a) ✅ 303–304**：kafka-2 有 300–302，新 leader 从 303 接着写。

**(b) ✅** kafka-1 回来后，按新 leader 的 `leader-epoch-checkpoint`（「第 N 代　从 303 开始」）截掉自己的 303、304，再从 kafka-2 抄。最后**两台的 303、304 都是 T3 写的新消息**，原来的 303、304 两台上都没了。

**(c) ✅ 丢 2 条（原来的 303、304），生产者不知道**：`acks=1` 下它早就收到了「成功」。

**(d) ❌ 收到几条成功要看分批，但丢失条数一定是 0**

T1 时 ISR 是 1、2，`acks=all` 要两台都有才回成功：

| offset | kafka-2 有吗 | `acks=all` 回成功吗 |
|---|---|---|
| 300–302 | 有 | 能回（如果它们和 303、304 不在同一批） |
| 303–304 | 没有 | **不回** |

- **确认是按批（batch）回的**：如果 300–304 是同一批发的，要等整批都抄完才回，T1 时**一条成功都没有**；如果 300–302 是单独一批，这批就已经成功了。你说「不会收到成功」，在同一批的情况下是对的。
- **关键是丢了几条：0 条。** 没收到成功的消息还留在生产者手里。kafka-1 断网后，生产者连不上它，去找新 leader kafka-2，把**没确认的重发**过去，写进去才回成功。
- 你写的「丢了 302–304」有两处问题：302 kafka-2 已经抄到了，本来就不会丢；303、304 会被重发，也不会丢。
- 已确认的 300–302 在 kafka-2 上本来就有，新 leader 不会截掉它们。

**对比**

| | `acks=1` | `acks=all` |
|---|---|---|
| T1 生产者以为成功的 | 300–304 全部 | 只有 kafka-2 也有的部分（看分批） |
| 303、304 的下场 | 被截掉，**丢了，生产者不知道** | 没确认 → **重发**到新 leader |
| 最后丢几条 | 2 | **0** |

**一句话：`acks=1` 是「告诉你成功了，但可能没了」；`acks=all` 是「没抄全就不告诉你成功，没成功的会重发」。所以换 leader 时，`acks=all` 丢的条数恒为 0。**

**追问：「没收到成功的消息还在生产者手里」，生产者是谁？Java 发送端还是 kafka-1？**

**是 Java 发送端**（你程序里的 `KafkaProducer` 客户端进程）。kafka-1 是收消息的 broker（这个分区的 leader），不是生产者。

T1 那一刻，303、304 同时在三处：

| 位置 | 有吗 | 说明 |
|---|---|---|
| Java 生产者内存 | ✅ | 已发出但没确认的批次一直留在缓冲区，确认后才删 |
| kafka-1（leader）磁盘 | ✅ | 写进去了，但它断网了；回来后会被截掉 |
| kafka-2（follower）磁盘 | ❌ | 只抄到 302 |

接下来：生产者等不到确认 → 问集群新 leader 是谁 → 从**自己内存**取出 303、304 重发给 kafka-2 → 成功后才删。**真正保住数据的是 Java 生产者手里那份**；所以生产者重发前被 `kill -9`，消息就真没了。

**追问：确认不是按批吗？300–304 是一批的话，重发给 kafka-2 的是几条？kafka-1 写入的那份怎么处理？**

确认按批，**follower 抄数据也按批**：一批要么整批抄到，要么整批没抄到。

- 题目说「kafka-2 抄到 302」，说明 **300–302（批 A）和 303–304（批 B）是两批**：批 A 已确认、已从生产者内存删掉；批 B 没确认，**重发的是这 2 条**。
- 如果 300–304 真是同一批：kafka-2 整批都没有（只到 299），生产者把**这 5 条整批重发**，kafka-2 写到 300–304，不会重复。
- kafka-1 磁盘上多出来的部分：它回来后变成 follower，按 `leader-epoch-checkpoint` **截掉**，再从 kafka-2 抄（抄到的是重发后的那份）。**数据以新 leader 为准，旧 leader 多出来的一律截掉。**
- 留给第 4 题：如果 kafka-2 已经整批抄到、只是确认没回到生产者，重发会不会写出两份？

**追问：kafka-2 已写入重发的 303–304，又新写了 305–306。kafka-1（恢复前有 300–304）恢复后的数据和逻辑是怎样的？**

恢复那一刻：

| offset | kafka-1（第 N-1 代） | kafka-2（第 N 代，checkpoint 有「N　303」） |
|---|---|---|
| 300–302 | 批 A | 批 A |
| 303–304 | 批 B（原来写的） | 批 B（**生产者重发的**） |
| 305–306 | 没有 | 新写的 2 条 |

步骤：

1. 从控制器得知 leader 是 kafka-2，转成 follower。
2. 问 kafka-2：「我最后一代是 N-1，你那边 N-1 代在哪结束？」→ 答：303（第 N 代从 303 开始）。
3. **截断到 303**：删掉自己原来的 303–304。
4. **从 303 开始抄**：抄来重发的 303–304 和 305–306，checkpoint 也多一行「N　303」。
5. 追平后重进 ISR；如果它是首选 leader，约 5 分钟后拿回 leader。

最终两台完全一样：300–302 批 A、303–304 重发的批 B、305–306 新消息。

**易错点：原来的 303–304 和重发的内容一样，为什么还要删？** Kafka 对齐时**不比内容，只比「代数 + offset」**：N-1 代在新 leader 上到 303 前就结束了，303 之后一律以新 leader 为准。内容一样（`acks=all` 重发）还是完全不同（`acks=1` 丢消息），处理方式都一样。**一句话：按「代数 + offset」找分叉点，分叉点之后全删，再从新 leader 抄。**

---

## 第 4 题：时间线推演（acks=all + 生产者重发）

副本 3、`min.insync.replicas=2`、`acks=all`，leader 是 kafka-1，ISR 1,2,3。

1. 生产者发了 5 条，kafka-1 写进去了，kafka-2 抄完了，kafka-3 还没抄完。
2. kafka-1 断电。
3. kafka-2 当选新 leader。

(a) 第 1 步结束时，生产者收到成功了吗？为什么？
(b) 新 leader 是 kafka-2，它已经有这 5 条了。生产者接下来会怎么做？
(c) 生产者重发后，会不会在 kafka-2 上写出重复的 5 条？靠什么避免？（提示：第 3、4 课讲过）

### 你的回答
a 不会收到成功 会重发  等到第3步的时候 Kafka2当选leader Kafka-3会重新抄Kafka-2的副本
b 生产者重发
c 不确定



### 讲评

**总评**：(a)(b) ✅。(c) 没答出：靠的是**幂等**，第 4 课的 `.snapshot` 和第 3 课讲重复发送时都出现过。这题把三课串起来了。

**(a) ✅ 没收到成功，理由补全**

- ISR 是 1、2、3，**kafka-3 还在 ISR 里**，它没抄完，`acks=all` 就不回成功。kafka-2 抄完了也不够，要 ISR 全员。
- 你说「kafka-3 会重新抄 kafka-2」✅：kafka-2 当选后，kafka-3 改为跟新 leader 抄。

**(b) ✅ 生产者重发**

这 5 条没确认，还在 Java 生产者内存里。连接断开后，它去问新 leader 是谁（kafka-2），把这一批**整批重发**过去。

**(c) 不会重复，靠的是幂等（`enable.idempotence=true`，3.0 起默认）**

1. **每批都带「身份证」**：生产者启动时领一个 producerId，往每个分区发的消息依次编序号。这一批在 batch 头里写着「producerId = X，序号 0–4」。第 4 课 `kafka-dump-log` 里的 `producerId`、`baseSequence`、`lastSequence` 就是它。
2. **新 leader 也认得这张身份证**：kafka-2 抄数据时，抄来的 batch 头里带着 producerId 和序号，所以它也知道「producerId X 在这个分区已经写到序号 4」。这份状态在内存里，也定期存成 `.snapshot`（第 4 课）。
3. **重发到了 kafka-2**：它一查，producerId X 的序号 0–4 已经有了，**不再写一遍，直接回成功**。

结果：kafka-2 上只有一份，生产者收到成功，下游不会读到重复。

**如果关掉幂等**（`enable.idempotence=false`）：kafka-2 会把重发的 5 条当成新消息再写一遍，同样的 5 条在分区里出现两次，下游读到重复。

**幂等管不到的情况**（第 3 课「重复发送」）：它只认**同一个生产者实例、同一个分区**里的序号。

| 场景 | 会重复吗 |
|---|---|
| 生产者内部自动重试（本题） | 不会，幂等去重 |
| 业务代码自己再调一次 `send()` | 会，是新的序号 |
| 生产者重启后重发 | 会，换了新的 producerId |

**三课串起来**

| 课 | 讲了什么 | 在本题里的作用 |
|---|---|---|
| 第 3 课 | 幂等只防内部重试 | 本题就是内部重试，所以能防 |
| 第 4 课 | batch 头里的 producerId / sequence、`.snapshot` | 新 leader 靠它认出「这批我有了」 |
| 第 7 课 | `acks=all` 没确认就重发 | 产生了重发，才需要去重 |

**一句话：`acks=all` 保证不丢（没确认就重发），幂等保证不重（重发的认得出来）。两个一起开，换 leader 时才能不丢也不重。**

---

## 第 5 题：选主原则

副本 3，ISR 只剩 kafka-1（kafka-2、3 都掉队了，但进程活着），leader 是 kafka-1。这时 kafka-1 宕机。

(a) 默认配置下，这个分区会怎样？能读能写吗？
(b) 如果把 `unclean.leader.election.enable` 改成 true，会怎样？换来什么、付出什么？
(c) 订单 topic 和埋点 topic，你各会怎么设这个配置？

### 你的回答
a. leader:none  不能读与写
b  改完后leader是Kafka-2或者Kafka-3 看谁的副本节点同步的数据完整 谁当选leader
c 订单保证不丢 acks=all  min.insync.replicas=2
埋点保证性能 acks=1 甚至 acks=0 保证高性能写入



### 讲评

**总评**：(a) ✅。(b) 方向对，但「看谁数据完整」不对，也没答换来什么、付出什么。(c) 答成了 `acks` / `min.insync`，问的是 `unclean.leader.election.enable`。

**(a) ✅ `Leader: none`，读写都不行**

和第 1 题分区 2 是同一个状态：ISR 最后一个成员 kafka-1 挂了，它仍留在 ISR 里；kafka-2、3 掉队，没资格当 leader。分区离线，**一直等到 kafka-1 回来**。

**(b) ⚠️ 会从活着的 kafka-2、3 里选一个，但不会挑「数据最完整」的**

- unclean 选主**不比较谁的数据多**，控制器按 `Replicas` 的顺序挑第一个活着的副本直接上任。
- 就算挑到的那个碰巧多一些，它也是**掉队的**，一定缺着 kafka-1 上已确认的消息。

| | 说明 |
|---|---|
| **换来** | **可用性**：分区马上有 leader，能读能写，不用等 kafka-1 |
| **付出** | **丢已确认的消息**：kafka-1 上有、新 leader 上没有的那段，生产者早已收到「成功」，却没了。kafka-1 回来后变成 follower，按新 leader 截掉这段，两台上都没了 |
| 附带 | 消费者可能读到「offset 往回跳」、数据前后对不上 |

**(c) ❌ 问的是 `unclean.leader.election.enable`**

| topic | 设置 | 理由 |
|---|---|---|
| 订单 | **false**（默认） | 宁可分区暂停几分钟，也不丢已确认的订单 |
| 埋点 | 可以 **true** | 丢一段埋点无所谓，写入不能停更重要 |

你写的 `acks` / `min.insync` 选型本身是对的，和这个配置是**同一个取舍的不同环节**：

| 环节 | 配置 | 订单 | 埋点 |
|---|---|---|---|
| 写入时等几份 | `acks` | all | 1 或 0 |
| 少于几份不让写 | `min.insync.replicas` | 2 | 1 |
| leader 挂了能不能选掉队的 | `unclean.leader.election.enable` | false | 可以 true |

**一句话：`unclean.leader.election.enable` 是「数据安全 vs 可用性」的最后一道闸。关着（默认）宁停不丢；打开则不停但会丢已确认的消息。**

---

## 第 6 题：配置挑错

下面三套线上配置，各有什么问题？怎么改？

- (a) 订单 topic：副本 3、`min.insync.replicas=3`、生产者 `acks=all`
- (b) 支付 topic：副本 3、`min.insync.replicas=2`、生产者 `acks=1`
- (c) 日志 topic：副本 1、生产者 `acks=all`，说「用了 acks=all 所以不会丢」

### 你的回答
a.数据保证完整 但是一旦挂了一台 写入将不可用 平衡取舍 改min.insync.replicas=2
b.数据不保证完整 可能会丢 支付场景一定要保证数据完整性 改acks=all
c.需要保证高可用写入 改 acks=0 或者 1


### 讲评

**总评**：(a)(b) ✅。(c) 没抓到要害：问题不在 `acks`，在**副本数 1**。

**(a) ✅ 挂一台就停写，改 `min.insync.replicas=2`**

副本 3 + `min.insync=3` 要求 3 份全在才让写，挂 1 台 ISR 剩 2 < 3，`acks=all` 全部被拒。改成 2 后，挂 1 台还能写，每条确认的消息仍有 2 份（复习区那张组合表里的「3 / 2 推荐」）。

**(b) ✅ 改 `acks=all`，补一句为什么这套配置特别有迷惑性**

`min.insync.replicas=2` 看着很安全，但它**只管 `acks=all`**。生产者用 `acks=1`，这个配置**完全不起作用**，leader 写完就回成功，换 leader 时照样丢。这类配置最危险：**看起来安全，实际不安全**。

**(c) ⚠️ 问题在「副本 1」，`acks=all` 在这里等于 `acks=1`**

- 副本只有 1 份，ISR 里永远只有 leader 自己。`acks=all` 等「ISR 全员」，其实就是只等 leader 一台，**和 `acks=1` 没有区别**。
- 那台 broker 挂了：分区直接离线，读写都不行；磁盘坏了：数据**永久丢失**。
- 所以「用了 acks=all 所以不会丢」是错的。**不丢至少要有第二份副本**，`acks` 只决定「等几份」，前提是得有几份可等。

你的改法「改 `acks=0` 或 1」能提高写入性能，但**既没解决丢数据，也没解决高可用**，因为副本 1 时，挂一台照样停写。

按需求给两种改法：

| 需求 | 改法 |
|---|---|
| 日志真的不能丢 | 副本 3 + `min.insync=2` + `acks=all` |
| 允许丢一点，但希望挂 1 台不停写 | 副本 2（或 3）+ `acks=1`；`min.insync` 对 `acks=1` 不起作用，不用管 |
| 允许丢、追求极致性能 | 保持副本 1 可以，但要**改掉「不会丢」的说法**，`acks` 用 1 或 0 都一样不安全 |

**一句话：副本数决定「有几份可丢」，`acks` 决定「等几份才算成功」，`min.insync` 决定「少于几份不让写」。三者要一起看，单看一个都会被骗。**

---

## 第 7 题：看日志排查

某服务凌晨 03:10:00 到 03:10:50 一直报：

```
WARN [Producer clientId=order-svc] Got error produce response with correlation id 8812 on topic-partition orders-2, retrying (2147483615 attempts left). Error: NOT_LEADER_OR_FOLLOWER
WARN [Producer clientId=order-svc] Received invalid metadata error in produce request on partition orders-2 due to ... Going to request metadata update now
```

03:10:50 之后恢复正常，回调里**没有**任何失败。生产者用的是默认配置。

(a) 这 50 秒发生了什么？
(b) 消息丢了吗？为什么回调里没有失败？
(c) 如果同样的故障持续了 5 分钟，回调里会出现什么？多久之后出现？取决于哪个配置？

### 你的回答
首先c里的默认配置 具体是什么 这道题隐藏了配置细节 无法作答
a 所有节点都挂了 中间又有某台节点恢复当选leader 但是副本还没有同步完成
b 消息不会丢
c


### 讲评

**先回应你的问题：题目确实该把默认值列出来，这是出题的疏漏。** kafka-clients 3.x / 4.x 生产者跟这题有关的默认值：

| 配置 | 默认值 | 作用 |
|---|---|---|
| `acks` | all | 3.0 起 |
| `enable.idempotence` | true | 3.0 起，重试不写重复 |
| `retries` | 2147483647（int 最大值） | 次数几乎无限，**实际由下面的时间限制** |
| `delivery.timeout.ms` | **120000（2 分钟）** | 一条消息从 `send()` 起最多折腾多久，到期回调报失败 |
| `request.timeout.ms` | 30000 | 单次请求等 broker 回应多久 |
| `retry.backoff.ms` | 100 | 两次重试之间隔多久 |

日志里的 `retrying (2147483615 attempts left)` 就是「无限次数」那个默认值减掉已经重试的次数。

**总评**：(a) ❌ 判断错了；(b) ✅ 结论对，缺原因；(c) 因为缺默认值没答，下面补上。

**(a) ❌ 不是「所有节点都挂了」，是 orders-2 换了 leader**

- `NOT_LEADER_OR_FOLLOWER` 的意思是：**你发的这台 broker 已经不是 orders-2 的 leader 了。** 生产者手里的元数据旧了，还按老 leader 发。
- 第二行 `Going to request metadata update now`：生产者去拉新元数据，问「现在 leader 是谁」。
- 50 秒内反复出现，说明换 leader 花了一会儿（比如老 leader 宕机、被判死、选出新 leader），或者生产者刷新后又碰上一次切换。
- 常见原因：leader 所在 broker 宕机或重启（滚动发布）、首选 leader 自动回位、手动 `kafka-leader-election`。
- 如果「所有节点都挂了」，会看到 `Disconnected from node …`、连接被拒、`LEADER_NOT_AVAILABLE` 之类，而不是「你找错 leader 了」。broker 能回 `NOT_LEADER_OR_FOLLOWER`，说明**它活着**。
- 「副本还没同步完成」和这个报错无关。

**(b) ✅ 没丢；回调没失败，是因为重试在时限内成功了**

1. 每次被告知「不是 leader」，生产者就刷新元数据、隔 100 ms 再试，消息一直留在内存里。
2. 03:10:50 拿到新 leader，重发成功，broker 回确认，**回调收到的是成功**。
3. 整个过程约 50 秒，没超过 `delivery.timeout.ms` 的 2 分钟，所以回调里没有任何失败。
4. 幂等开着，重试也不会写出重复。

**这就是「短暂故障靠重试扛过去」**：WARN 刷了一屏，业务完全无感。所以 WARN 多不等于出了事故，要看回调里有没有失败。

**(c) 2 分钟后，回调收到 `TimeoutException`**

- 从这批消息创建算起满 **2 分钟**（`delivery.timeout.ms`），生产者放弃这批，回调报：`TimeoutException: Expiring N record(s) for orders-2: 120000 ms has passed since batch creation`。
- 故障持续 5 分钟，那么前 3 分钟里发出的消息会陆续失败；故障恢复后新发的消息正常。
- 想让更长的故障也扛过去：调大 `delivery.timeout.ms`。代价是失败要更久才知道，也更占内存。
- 补一个坑：故障期间消息不断堆在生产者内存里，默认缓冲区 `buffer.memory` 是 32 MB。堆满之后，`send()` 本身会**卡住**，最多 `max.block.ms`（默认 60 秒），然后直接抛异常。这时业务线程被阻塞，这是另一种表现。

**一句话：`NOT_LEADER_OR_FOLLOWER` = 在换 leader；2 分钟（`delivery.timeout.ms`）内换好了就无感，超过了回调报 `TimeoutException`。**

---

## 第 8 题：综合设计

你负责一个出票结果 topic，要求：

- 挂 1 台 broker 时，业务不能停写；
- 已经告诉上游「成功」的消息，一条都不能丢；
- broker 短暂抖动（1–2 分钟）时，生产者不要直接报失败。

请给出：副本数、`min.insync.replicas`、`acks`、`unclean.leader.election.enable`、`delivery.timeout.ms` 的取值，以及回调里失败时该怎么处理。每项说一句理由。

### 你的回答
min.insync.replicas 2 保证挂 1 台 broker 时，业务不能停写
acks all 保证不丢消息
unclean.leader.election.enable flase 保证数据不乱不丢
delivery.timeout.ms 2分钟 保证生产者短暂抖动（1–2 分钟）时不要直接报失败




### 讲评

**总评**：4 项取值大方向都对，但漏了两项：**副本数**和**回调失败怎么处理**。另外 `min.insync=2` 和 `delivery.timeout.ms` 的理由要修正。

**逐项**

| 项 | 你的答案 | 判定 | 说明 |
|---|---|---|---|
| 副本数 | 没写 | ❌ 漏了 | 要 **3**。只有副本 3 + `min.insync=2`，挂 1 台后 ISR 剩 2 ≥ 2，才能继续写。副本 2 + `min.insync=2` 挂 1 台就停写（第 6 题 (a) 的反面） |
| `min.insync.replicas` | 2 | ✅ 取值对，理由要补 | 它有两个作用：配合副本 3，挂 1 台不停写；**保证每条确认的消息至少 2 份**，这才是「不丢」的关键。它单独并不能保证不停写，要看副本数 |
| `acks` | all | ✅ | 补一句：`min.insync` 只对 `acks=all` 生效，两者必须一起用 |
| `unclean.leader.election.enable` | false（你写成 flase） | ✅ | 默认就是 false。宁可分区暂停，也不让掉队副本上任，丢已确认的消息 |
| `delivery.timeout.ms` | 2 分钟 | ⚠️ 偏紧 | 2 分钟就是默认值，抖动 1–2 分钟正好卡在边上：故障开始时创建的消息，到 2 分钟就超时；换 leader 还要额外花几秒到几十秒。要留余量，建议 **5 分钟（300000）**。代价是失败更晚才知道，消息在内存里堆得更多，要一起看 `buffer.memory`（默认 32 MB）和 `max.block.ms`（默认 60 秒） |
| `enable.idempotence` | 没写 | 补充 | 保持 true（默认）。重试时不会写出重复（第 4 题） |
| 回调失败处理 | 没写 | ❌ 漏了 | 见下 |

**回调失败怎么处理：这是第 2 条要求的关键**

「已经告诉上游成功的消息不能丢」，前提是：**只有回调确认成功之后，才能告诉上游成功**。`send()` 返回不算（第 5 课）。

1. **成功后再回复上游**：要么等回调成功再回（`send().get()` 或在回调里回复），要么先把出票结果落库，Kafka 回调成功后再标记「已发送」（outbox 模式）。
2. **回调收到异常时**：
   - 打日志，把异常和对应的 WARN 原因一起记下（第 7 课：回调只说超时，原因在 WARN 里）；
   - 把消息落到本地表 / 重试队列 / 死信 topic，**不要直接丢掉**；
   - 由定时任务补发；补发会产生新的 `send()`，幂等管不到，所以**下游要按出票单号做幂等**（第 3 课）；
   - 按失败条数告警。
3. **不要在回调里同步阻塞或无限重试**：回调跑在生产者的发送线程上，阻塞它会卡住所有发送。

**参考答案**

| 项 | 取值 | 理由 |
|---|---|---|
| 副本数 | 3 | 挂 1 台还剩 2 份 |
| `min.insync.replicas` | 2 | 挂 1 台还能写；每条确认的消息至少 2 份 |
| `acks` | all | 等 ISR 全员写完才算成功，换 leader 不丢 |
| `enable.idempotence` | true（默认） | 重试不重复 |
| `unclean.leader.election.enable` | false（默认） | 不让掉队副本上任，不丢已确认的消息 |
| `delivery.timeout.ms` | 300000（5 分钟） | 1–2 分钟抖动靠重试扛过去，留出换 leader 的余量 |
| 回复上游的时机 | 回调成功之后 | `send()` 返回 ≠ 成功 |
| 回调失败 | 记日志 + 落本地 / 死信 + 补发 + 告警；下游按单号幂等 | 「失败」不能变成「丢失」 |
| 运维 | broker 分散机架 / 可用区；ISR 收缩就告警 | 别让 2 台同时挂 |

**一句话：副本 3 + `min.insync=2` + `acks=all` + 幂等 + 禁止 unclean，保证「不停写、不丢、不重」；`delivery.timeout.ms` 放宽，扛住短抖动；回调成功才算成功，失败了要落地补发。**

---

## 本轮总结

| 题 | 结果 | 要记住的 |
|---|---|---|
| 1 读 describe | (b) 对，(a)(c) 半对 | 挂了的 broker 不会是任何分区的 leader；不在某分区 ISR 只说明掉队；ISR 最后一员挂了仍留在 ISR，分区离线 |
| 2 acks=all 等谁 | ✅ 全对 | 等 ISR 全员；慢副本拖慢写入直到被移出（约 30 秒） |
| 3 acks=1 时间线 | (a)(b)(c) 对，(d) 错 | `acks=all` 换 leader 丢 0 条；确认和抄写都按批；按「代数 + offset」截断 |
| 4 acks=all 重发 | (a)(b) 对，(c) 没答 | 不重复靠幂等：batch 带 producerId + 序号，新 leader 也认得 |
| 5 选主原则 | (a) 对，(b)(c) 偏 | unclean 选主不比数据多少；换可用性、丢已确认的消息；订单 false、埋点可 true |
| 6 配置挑错 | (a)(b) 对，(c) 偏 | 副本 1 时 `acks=all` = `acks=1`；`min.insync` 对 `acks=1` 不起作用 |
| 7 看日志排查 | (b) 对，(a) 错 | `NOT_LEADER_OR_FOLLOWER` = 换 leader，broker 活着；2 分钟（`delivery.timeout.ms`）内换好则无感 |
| 8 综合设计 | 方向对，漏 2 项 | 副本 3；回调成功才回复上游，失败落地补发、下游幂等 |
