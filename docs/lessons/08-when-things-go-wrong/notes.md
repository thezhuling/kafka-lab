# 第 8 课：出错时会怎样：回到真实的生产问题

**状态**：10-14 备课，10-30 预测与第一部分，11-02 第二部分与讲评（预测 3 题、课后 3 题）。

**一句话**：一批处理得比 `max.poll.interval.ms` 还久，消费者就会被踢出组：提交失败、从旧书签重读，同一批反复处理，书签不动，这就是风暴。`send()` 的失败只走回调或 Future，两个都不接，消息丢了程序也毫无迹象。

## 1. 四条要点

**① 一批时间 > `max.poll.interval.ms` 就被踢**

一批要处理多久 = 一次拿几条（`max.poll.records`，默认 500）× 每条多久。超过 `max.poll.interval.ms`（默认 5 分钟）就被踢。

| 时刻（一批 15 秒，上限 10 秒） | 发生什么 |
|---|---|
| 0 秒 | `poll()` 拿到 10 条，开始处理 |
| 约 10 秒 | 超时，心跳线程替它发 LeaveGroup，打印 WARN `consumer poll timeout has expired` |
| 约 15 秒 | 主线程处理完，提交书签，报 `CommitFailedException` |
| 紧接着 | 分区被收走；下一次 `poll()` 重新入组 |
| 入组后 | 从**旧书签**开始（这次没有书签，按 `earliest` 从 task-1），同一批再来一遍 |

- **提交失败在重新入组之前**：被踢后主线程还在干活，干完提交失败，下一次 `poll()` 才入组。
- 线上搜 `consumer poll timeout has expired`，broker 日志和客户端 WARN 都有这句。

**② 两个超时别混：进程活着、心跳正常，也会因为太慢被踢**

| 配置 | 谁检查 | 检查什么 | 默认 |
|---|---|---|---|
| `session.timeout.ms` | broker 上的协调者 | 进程还活着吗（心跳） | 45 秒 |
| `max.poll.interval.ms` | 消费者自己的心跳线程 | 主线程还在调 `poll()` 吗 | 5 分钟 |

**③ 风暴：根因是一批太慢，书签没提交只是结果**

- 特征：提交失败、从旧书签重读、书签不动。线上 LAG 不降或上涨；下游把同一批反复处理（重复通知、重复写库），后面的消息轮不到。
- 风暴案例：77 × 4 秒 = 308 秒 > 300 秒。三种改法：

| 改法 | 类型 | 代价 |
|---|---|---|
| 调小 `max.poll.records`（比如 50 条，约 200 秒） | 配置 | 每条还是 4 秒，吞吐没变 |
| 调大 `max.poll.interval.ms` | 配置 | 风暴止住，但真卡死时要更久才发现 |
| 去掉逐条同步：异步发送，批末 `flush()`（第 6 课） | 代码 | 要改代码、处理回调失败，但治本 |

- **丢给线程池不等于解决**：主线程继续 `poll()` 不超时了，但书签可能先于处理完成提交，进程一崩就丢，分区内顺序也会乱。
- 和 RocketMQ 对照：push 消费者慢不会被踢，单条超过 `consumeTimeout`（默认 15 分钟）重新投递。

**④ `send()` 的失败只走回调或 Future**

- 不挂回调、丢掉 Future：程序打印「正常结束」，2 MB 的 msg-2 就没了，broker 上也看不出来（它根本没收到）。
- 失败发生的位置不同，回调来的时间不同：

| 失败 | 在哪查出 | 回调什么时候来 |
|---|---|---|
| 消息太大（`RecordTooLargeException`） | `send()` 调用里，进缓冲区之前 | **当场**，在 `send()` 返回前 |
| `NOT_ENOUGH_REPLICAS`、连不上 leader | 发给 broker 之后 | 之后，由发送线程调用 |

- 查出来也不抛异常，而是交给回调，再返回一个已失败的 Future。
- 2 MB 消息是被**生产者自己**的 `max.request.size`（1 MB）拦下的，没到 broker。
- 发送代码最少要加回调：`e != null` 时记日志（带 key、异常）并计失败数告警。不用 `get()`（会变成逐条同步）。消息太大重试没用，要落死信或拆分。
- 和 RocketMQ 对照：RocketMQ `send(msg)` 默认同步，失败直接抛异常。

## 2. 我错过的点

| 题 | 我答的 | 应该是 |
|---|---|---|
| 预测 2 | 下一次 `poll()` 读「组最新的点位」 | 从已提交的旧书签读；这次没书签，从 task-1 开始 |
| 预测 3 | 2 MB 被 broker 上限拒绝 | 被生产者的 `max.request.size` 拦下（题目措辞写成了「broker 上限」，是我出题的问题） |
| 课后 1 | 顺序是被踢 → 又入组 → 提交失败；风暴是因为书签从没提交成功 | 提交失败在重新入组之前；根因是一批时间超过上限，没提交是结果 |
| 课后 2 | 算对 308 秒；改法写「按批异步消费」 | 要补全三种改法；分清「异步发送」（可以）和「丢线程池」（有丢和乱序风险） |
| 课后 3 | 有点懵 | 做完第二部分后讲清：不接回调和 Future 就什么都看不到 |

预测 1（处理超时、书签不前进）答对。

## 3. 结果速查

条件：单节点，topic `slow-demo` 1 个分区 20 条任务；`SlowConsumer` 每条 1.5 秒，`max.poll.interval.ms` 缩到 10 秒，每批处理完手动提交。

| 运行 | 结果 |
|---|---|
| 一批 10 条（15 秒） | 约 10 秒时 WARN；提交报 `CommitFailedException`；每轮都从 task-1 开始；CURRENT-OFFSET `-`、LAG `-`（从没提交成功，没有书签） |
| 一批 5 条（7.5 秒） | 没有 WARN；提交成功 4 次（5 → 10 → 15 → 20）；CURRENT-OFFSET 20、LAG 0 |

broker 日志（10-30）：

```text
18:46:37  Stabilized group slow-demo generation 1
18:46:48  left group ... consumer poll timeout has expired
18:46:53  Stabilized group slow-demo generation 3
18:47:03  left group ... consumer poll timeout has expired
```

入组到被踢约 10 秒；被踢到再入组约 5 秒（这批剩下的 5 秒）；generation 每轮 +2。

`silent-demo`（每次发 3 条，第 2 条 2 MB）：

| 运行 | 结果 |
|---|---|
| 不挂回调 | 程序不报错，只写入 msg-1、msg-3（offset 0、1） |
| 挂回调 | 第 2 条回调 `RecordTooLargeException: The message is 2000093 bytes ... max.request.size configuration`，打印在「send() 已返回」之前；msg-1、msg-3 写到 offset 2、3 |

## 4. 连回生产

- **风暴案例**：77 条 × 4 秒 = 308 秒 > 300 秒 → 风暴。和第 6 课一起看：每条 4 秒是「同步发送 × linger 2 秒」，根治是异步发送 + 批末 `flush()`。
- **某发送服务**：`send()` 后不看回调，失败静默丢失。最少挂回调记日志、计数告警。深度实验 1、4 证明了 `BufferExhaustedException`、`RecordTooLargeException` 都只在回调里。
- 线上排查被踢：搜 `consumer poll timeout has expired`；看 LAG 是否不降、下游是否重复处理同一批。

## 5. 这次没测、别当结论的

- generation 在 18:48:38 回到过 1 一次：推断是后台清理空组时碰上了空窗，没找到直接日志。
- 两个终端的打印没有发给我，表里的数据来自 broker 日志、组状态、`silent-demo` 的实际内容和 10-14 预演。
- 线程池处理的丢消息和乱序：只讲了，没测。

## 6. 自测题（先答再展开）

⚠️ = 我当时答错或没答出的题。

<details>
<summary>1. ⚠️ 一批 15 秒，max.poll.interval.ms 10 秒。把一轮按顺序说一遍。提交失败发生在重新入组之前还是之后？</summary>

拿到一批 → 约 10 秒被踢（WARN）→ 约 15 秒处理完、提交报 `CommitFailedException` → 分区被收走 → 下一次 `poll()` 重新入组 → 从旧书签再来。提交失败在重新入组之前。
</details>

<details>
<summary>2. 进程活着、心跳正常，消费者会被踢吗？</summary>

会。心跳管 `session.timeout.ms`；主线程超过 `max.poll.interval.ms` 没调 `poll()`，心跳线程会替它发 LeaveGroup。
</details>

<details>
<summary>3. ⚠️ 线上消费一直被踢，LAG 和下游分别会看到什么？</summary>

LAG 不降或上涨（新组没书签时显示 `-`）；下游反复处理同一批，副作用重复，后面的消息轮不到。
</details>

<details>
<summary>4. ⚠️ 风暴案例的 3 种改法和代价？</summary>

调小 `max.poll.records`：吞吐不变。调大 `max.poll.interval.ms`：卡死发现更慢。异步发送 + 批末 `flush()`：要改代码、处理回调失败，但治本。
</details>

<details>
<summary>5. ⚠️ 把消息丢给线程池、主线程继续 poll()，有什么风险？</summary>

书签可能先于处理完成提交，进程一崩就丢；并发处理还会打乱分区内顺序。
</details>

<details>
<summary>6. ⚠️ 发 2 MB 消息，不挂回调不看 Future，会怎样？是谁拒绝的？</summary>

程序不报错，消息没了。生产者自己的 `max.request.size`（默认 1 MB）在 `send()` 里拦下，根本没到 broker。
</details>

<details>
<summary>7. ⚠️ 为什么消息太大的回调，打印在「send() 已返回」之前？</summary>

大小检查在 `send()` 调用里、进缓冲区之前做，查出来当场调用回调，再返回已失败的 Future，不抛异常。
</details>

<details>
<summary>8. ⚠️ 改 某发送服务 的发送代码，最少要加什么？为什么不用 get()？</summary>

挂回调，失败时记日志并计数告警。不用 `get()` 是因为逐条等确认会变成同步发送，吞吐受限（第 6 课）。消息太大重试没用，要落死信或拆分。
</details>

## 7. 命令与材料

| 想做什么 | 命令 |
|---|---|
| 复现风暴 / 正常速度 | `bin/learn SlowConsumer 1500 10`；`bin/learn SlowConsumer 1500 5` |
| 看书签、LAG | `bin/k kafka-consumer-groups --describe --group slow-demo` |
| broker 日志看入组和被踢 | `docker logs --since 10m bootcamp-kafka 2>&1 \| grep 'slow-demo' \| perl -ne 'print "$1  $2\n" if /^\[\S+ (\S+?),\d+\].*?(Stabilized group \S+ generation \d+\|left group.*poll timeout has expired)/'` |
| 不挂回调 / 挂回调发送 | `bin/learn SilentProducer`；`bin/learn SilentProducer callback` |

- 这课在单节点上做（第 7 课最后切回）。`learn/SlowConsumer.java`、`SilentProducer.java`：IDEA 提示「在源码目录之外」时不要点修复。
