# 第 5 课：用 Java 写最小的生产者和消费者

**状态**：10-12 备课，10-13 实践（7 步、判断题 4/4）。

**一句话**：`send()` 只是把消息放进内存就返回，回调才说明写到了 broker；不 `close()` 就退出，缓冲区里的消息静默丢失。消费者正常关闭会提交书签并说「我走了」；被强杀两样都不做，所以会重复读，组还要等 45 秒才发现。

## 1. 四条要点

**① `send()` 是异步的：返回时消息还在生产者内存里**

| 阶段 | 发生了什么 | 实测（从生产者创建算起） |
|---|---|---|
| `send()` 返回 | 消息放进**生产者内存缓冲区**（按分区攒成 batch），马上返回。第 1 条慢，要先拉元数据 | 约 +196 ms，后面每条只差 1–3 ms |
| 后台发送线程发出 | 等 `linger.ms`（本课故意设 1000）攒批，再按批发给 broker | — |
| 回调「已写入」 | broker 确认后才调用。一个分区一批，**顺序 ≠ 发送顺序** | 约 +1241 ms |
| `close()` 完成 | 把缓冲区剩下的发完、等确认，再关闭 | 约 +2232 ms |

- 比方：`send()` = 把包裹交给公司前台，前台说「收到」你就回工位了，包裹还在前台。快递员（发送线程）每 1 秒来收一次件，送到仓库（broker）后你收到签收短信（回调）。
- 想知道成功与否，只能看回调，或者 `send(record).get()` 同步等结果（每条都等，吞吐低）。
- 和 RocketMQ 正好相反：RocketMQ `send(msg)` 默认同步、返回 `SendResult`；Kafka `send()` 天生异步、返回 `Future`。

**② 不 `close()` 就退出：静默丢失**

- `no-close` 时一条都没写进去，topic 还是 5 条，**没有任何报错**。JVM 一退出，后台发送线程跟着没了。
- 证据：producerId 从 7000 直接跳到 7002，7001 很可能就是这次：领了编号，消息没发出去。
- `close()` 发完缓冲区、等确认再关闭；`flush()` 也发完，但不关闭。退出前至少调一个。

**③ 消费者：自己写 `poll()` 循环，用 `wakeup()` 正常关闭**

- 每次 `poll()` 返回一批，处理完再调下一次。书签每 5 秒自动提交，**提交动作发生在 `poll()` 里面**；`close()` 时再提交一次，并离开消费组。
- `KafkaConsumer` 不是线程安全的，`wakeup()` 是唯一能从别的线程调的方法。关闭钩子调 `wakeup()`，让 `poll()` 抛 `WakeupException`，主线程跳出循环去 `close()`。
- 最少配置：生产者 = `bootstrap.servers` + key/value serializer；消费者再加 `group.id`、deserializer，建议 `auto.offset.reset=earliest`。

**④ 正常关闭 vs 被强杀**

| | 正常关闭（Ctrl-C → `wakeup()` → `close()`） | 被强杀（`kill -9`、`halt`、断电） |
|---|---|---|
| 退出前提交书签 | ✅ 提交 | ❌ 停在最近一次自动提交（最多 5 秒前） |
| 告诉协调者「我走了」（LeaveGroup） | ✅ 发 | ❌ 不发 |
| 组多久发现它离开 | 立刻 | 等 `session.timeout.ms`，默认 **45 秒** |
| 马上重启 | 立刻分到分区，从最新书签接着读 | **卡约 45 秒**才收到消息，并把没提交的部分**再读一遍** |
| 语义 | 不丢不重 | **至少一次**：不丢，但可能重复 |

- 比方：值班员每 5 秒在登记簿写一次页码。正常下班先写最新页码、再打招呼；猝死两样都没做，前台要等 45 秒才确认他不在，接班的人从旧页码开始，把他最后看过的几页再看一遍。
- 死掉的成员在这 45 秒里还挂在组里，它占着的分区没人读。

## 2. 我错过的点

这课课后问题没有单独作答，做完说「有点懵」，换成「寄快递」「值班员」两个比方讲完后，判断题 4/4 全对。懵的地方是：

| 容易这么想 | 实际是 |
|---|---|
| `send()` 返回了，消息就在 broker 上了 | 还在生产者内存里；回调「已写入」才说明到了 broker |
| 不调用 `close()`，程序会报错提醒 | 没有任何报错，5 条静默丢失 |
| 「已写入」的顺序和发送顺序一样 | 按分区一批一批回来，只有分区内有序 |
| 第 1 条 `send()` 慢，是因为发得慢 | 是在拉元数据，后面每条只要 1–3 ms |
| 消费者重启后不会重复 | 被强杀时书签没提交，会再读一遍 |

操作上也有一处：第 7 步崩溃后约 83 秒才重启，broker 已经把死掉的成员清掉了，所以没碰上 45 秒等待。

## 3. 结果速查

条件：topic `java-demo`，3 个分区，`linger.ms` 1000，组 `java-demo`，自动提交每 5 秒。

| 检查点 | 结果 |
|---|---|
| ① 发 5 条并 `close()` | send() 约 +196 ms 返回；已写入约 +1241 ms，按分区成批；close() 约 +2232 ms；消费者收到 5 条（order-1 在分区 1，order-2、3 在分区 0，order-4、5 在分区 2） |
| ② 发 5 条、不 `close()` | 没有「已写入」；消费者没收到；topic 还是 5 条 |
| ③ 正常关闭后 | 书签 2 / 1 / 2（合计 5），LAG 0，`CONSUMER-ID` 是 `-` |
| ④ 再发 3 条，crash 模式读 | 约 1 秒收到 order-1、2、3；书签合计还是 5，LAG 3；`CONSUMER-ID` **不是空的** |
| ⑤ 崩溃后马上重启 | 约 44 秒后才收到；还是 order-1、2、3，**重复读了一遍** |
| ⑥ 之后 | 书签 4 / 2 / 2（合计 8），LAG 0 |

实测 broker 日志：crash 模式 23:45:13 入组，23:45:58（45 秒后）`has failed, removing it`；正常关闭时是 `explicit LeaveGroup`。

## 4. 连回生产

- 生产代码 `send()` 后从不看回调、退出前也不 `close()` / `flush()`，消息丢了都不知道。第 8 课的 某发送服务 就是这一类。
- 消费逻辑要能承受重复：自动提交每 5 秒一次，处理完还没提交就被杀，重启会重复处理（幂等）。
- 发版时用正常关闭（SIGTERM），不要 `kill -9`：否则组要等 45 秒，期间这些分区没人读。

## 5. 这次没测、别当结论的

- 45 秒等待：这次重启太晚没碰上，结论来自 10-12 备课实测（约 44 秒）和 broker 日志。
- 手动提交、`send().get()` 同步发送：只讲了，没测（第 6 课测了同步发送）。

## 6. 自测题（先答再展开）

⚠️ = 我当时懵过的地方。

**判断题**

<details>
<summary>A. ⚠️ send() 返回了，消息就已经在 broker 上了</summary>

错。返回时消息还在生产者内存里；回调「已写入」才说明到了 broker。
</details>

<details>
<summary>B. ⚠️ 不调用 close()，程序会报错提醒你消息没发出去</summary>

错。没有任何报错，5 条静默丢失。
</details>

<details>
<summary>C. 消费者被强杀后重启，可能把之前读过的消息再读一遍</summary>

对。书签没来得及提交，从旧位置读，这就是「至少一次」。
</details>

<details>
<summary>D. 消费者正常关闭和被强杀，组发现它离开的速度一样</summary>

错。正常关闭会说「我走了」，组立刻知道；强杀要等 45 秒心跳超时。
</details>

**问答题**

<details>
<summary>1. 一个服务每处理完一条订单就 send() 一条消息，然后立刻 System.exit(0)。会有什么问题？</summary>

`send()` 只是放进内存，进程一退出，还没发出去的消息就丢了，而且没有任何报错。退出前要 `close()` 或 `flush()`。
</details>

<details>
<summary>2. ⚠️ 连发 5 条，回调「已写入」的打印顺序是 2、3、1、4、5，为什么和发送顺序不一样？</summary>

回调按 batch 回来，一个分区一批，同一批一起被确认。order-2、3 在同一个分区先被确认。只保证分区内有序。
</details>

<details>
<summary>3. 想在发送失败时知道并处理，有哪两种写法？</summary>

传回调，在回调里检查 `exception`；或者 `send(record).get()` 同步等结果（会抛异常），代价是每条都要等 broker 确认，吞吐低。
</details>

<details>
<summary>4. 消费者每 5 秒自动提交一次书签。它刚处理完 200 条、还没到下一次提交时被 kill -9，重启后会怎样？</summary>

从上一次提交的书签开始读，这 200 条里没提交的部分会被再处理一遍。所以消费逻辑要能承受重复（幂等）。
</details>

<details>
<summary>5. ⚠️ 为什么 Ctrl-C 关掉消费者后马上重启不用等，而 kill -9 之后马上重启要等 40 多秒？</summary>

Ctrl-C 走正常关闭：提交书签，并发 LeaveGroup 告诉协调者「我走了」，组立刻再均衡。kill -9 什么都来不及做，协调者只能等 `session.timeout.ms`（45 秒）没收到心跳才把它移出组，新消费者要等这一步完成才能分到分区。
</details>

<details>
<summary>6. 为什么关闭消费者要在关闭钩子里调 wakeup()，而不是直接调 close()？</summary>

`KafkaConsumer` 不是线程安全的，关闭钩子跑在另一个线程，只能调 `wakeup()`。它让主线程正在 `poll()` 的地方抛 `WakeupException`，主线程跳出循环后自己调 `close()`。
</details>

## 7. 命令与材料

**最小配置**（`learn/MyProducer.java`、`learn/MyConsumer.java`）：

| 程序 | 配置 / 代码 | 作用 |
|---|---|---|
| 生产者 | `BOOTSTRAP_SERVERS_CONFIG = "127.0.0.1:9092"` | 连哪台 broker |
| 生产者 | `KEY_/VALUE_SERIALIZER_CLASS_CONFIG` | 字符串怎么转成字节 |
| 生产者 | `LINGER_MS_CONFIG = 1000` | 故意攒 1 秒再发 |
| 生产者 | `producer.send(record, (metadata, exception) -> …)` | 第二个参数是回调，broker 确认后才调用 |
| 生产者 | `producer.close()` | 发完缓冲区、等确认，再关闭 |
| 消费者 | `GROUP_ID_CONFIG = "java-demo"`、`AUTO_OFFSET_RESET_CONFIG = "earliest"` | 组名；没书签时从最早读 |
| 消费者 | 关闭钩子里 `consumer.wakeup()` | Ctrl-C 时叫醒 `poll()` |
| 消费者 | `consumer.poll(Duration.ofSeconds(1))` | 最多等 1 秒，有消息就返回一批 |
| 消费者 | `catch (WakeupException e)` → `consumer.close()` | 正常关闭：提交书签、离开消费组 |
| 消费者 | `Runtime.getRuntime().halt(1)`（`crash` 模式） | 进程立刻死掉，什么都不执行 |

| 想做什么 | 命令 |
|---|---|
| 运行消费者 / crash 模式 | `bin/learn MyConsumer`；`bin/learn MyConsumer crash` |
| 发 N 条并 `close()` / 不 `close()` | `bin/learn MyProducer 5`；`bin/learn MyProducer 5 no-close` |
| topic 一共几条 | `bin/k kafka-get-offsets --topic java-demo`（3 个分区末尾相加） |
| 组的书签、LAG、成员 | `bin/k kafka-consumer-groups --describe --group java-demo` |

- 坑：`bin/learn` 只在 `learn/` 下找 `.java`。文件被移进 `src/main/java/` 会报 `Could not find or load main class`，移回去即可。
