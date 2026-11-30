# 深度实验 6：重发会造成重复和乱序，幂等都挡得住

**状态**：11-19 完成（预测 11 题、实验 10 个运行、自测 6 题已讲评）。建议重测自测第 3、4、5、6 题。

**一句话**：生产者重发是常事，回调和日志上看不出它有没有造成重复。开幂等时，broker 拿「寄件人编号 + 流水号」对号，同时挡住重复和乱序；关幂等时两样都挡不住。幂等挡不住业务自己补发和进程重启后的重发，还可能被一行配置悄悄关掉。

对应的生产经历：线上 kafka-clients 3.6.2，`enable.idempotence` 默认 `true`，但 某发送服务 实际开没开还没核对；实验 2 里 4.2.1 拆箱后出现过 `OUT_OF_ORDER_SEQUENCE_NUMBER`。

> 几个词：**在途** = 已发出、还没收到回执的箱子，`max.in.flight.requests.per.connection` 默认 5；**回执超时** `request.timeout.ms` 默认 30 秒，超时就断开连接重发；**过期** `delivery.timeout.ms` 默认 2 分钟，从 `send()` 算起，到期回调收到 `TimeoutException`。`retries` 默认约 21 亿（不限），两次之间等 100 ms。
>
> 怎么造故障：B、D 组用 `netem` 让 broker 的回执晚 400 ms（broker 收到就写，只是回执晚），`request.timeout.ms` 调成 300 ms；E 组 3 节点停掉 kafka-3，把 `min.insync.replicas` 每 0.2 秒在 3（不够副本，退回 `NOT_ENOUGH_REPLICAS`）和 2（收下）之间切。实验里的 300 ms、1 s 只是为了几秒出结果，机制和生产一样。
>
> 消息头带**发送编号**（第几个调 `send()`），读回来数三样：**重复**（同一编号出现第二次）、**乱序**（一个编号第一次出现时，前面已经有更大的编号）、**缺**（发过但磁盘上没有）。

## 1. 五条要点

**① 两个号：寄件人编号 + 流水号，关了幂等都不贴**

- 开幂等时，生产者启动就向 broker 要一个**寄件人编号**（producerId）。编号只存在进程内存里，**每次启动都是新号**（实测 17000 → 17001）。
- **流水号**按「寄件人 + 分区」从 0 数，每条 +1。一箱记着 `baseSequence ~ lastSequence`。
- 关幂等时，两个号都是 **-1**（意思是「没有」），broker 也不记账。

**② broker 拿账本对号，账本只记最近 5 箱**

| 来的箱子 | broker 怎么做 | 生产者、回调看到什么 |
|---|---|---|
| 正好是账上最后一号的下一号 | 写入、记账 | 成功 |
| 和最近 5 箱里某一箱完全一样 | **不写** | 成功，带当初的 offset |
| 跳号（比下一号大） | 拒收，回 `OUT_OF_ORDER_SEQUENCE_NUMBER` | 生产者当可重试错误重发，**回调最后是成功** |

- 账本只记 5 箱，所以开幂等时**在途最多 5 箱**。
- 「必须正好是下一号」这条规则同时挡住了重复和乱序。
- broker 回错误码 ≠ 回调失败：可重试的错误生产者自己重发，回调只报最后结果。

**③ 关幂等时，两种故障各造成一种问题**

| 故障 | 箱子写了没 | 生产者怎么做 | 磁盘上的结果 |
|---|---|---|---|
| 回执超时（`REQUEST_TIMED_OUT`） | 路上几箱**都写了**，只是回执没按时回来 | 断开连接，路上全部箱子作废重发 | 先顺着一遍、再整箱倒着重写一遍 → **重复**，不乱序 |
| 被退回（`NOT_ENOUGH_REPLICAS`） | 没写 | 几箱一起塞回队头 → **整箱倒序**重发，箱内不动 | **乱序**，不重复 |

- 倒序的样子（实测 `e-off5`）：10228 后面是 10233～37 ｜ 10230～32 ｜ 10229。
- 两种情况下回调**全是成功**，日志里都只有 `WARN Sender - … Got error produce response … retrying (… attempts left). Error: XXX`。开不开幂等，日志一模一样。
- 在途改成 1，只治乱序、不治重复（`e-off1` 乱序 0、重复 58），还降吞吐。开幂等后在途 5：重复 0、乱序 0。
- 开幂等时，被退回的箱子按**流水号**插回原位，超时重发的箱子被 broker 认出是重复。

**④ 回调：每条恰好回一次，失败 ≥ 缺**

- 每条 `send()` 的消息，回调**一定调一次**：成功或失败（过期原文 `Expiring N record(s) for <topic-分区>:1002 ms has passed since batch creation`）。所以发送 = 确认 + 失败。
- 失败 = 真没写进去的 + 写进去了但回执太晚的，所以**失败 ≥ 缺**，缺在 0 到失败数之间（实测 322 对 295、315 对 286）。从回调分不出哪条是哪种。
- 业务看到失败就再 `send()`：新消息拿**新流水号**，broker 认不出。真缺的被补上，「写了但回执晚」的变成重复。进程重启后的重发换了寄件人编号，也认不出。真要不重，靠业务唯一键在**消费端去重**。

**⑤ 幂等是「软」默认，会被悄悄关掉**

| 写法 | 冲突配置 | 结果 |
|---|---|---|
| 没明说 `enable.idempotence` | `acks=1`、`retries=0` | 悄悄关掉，打一行 **INFO** |
| 没明说 | 在途 > 5 | 4.2.1 **启动报错**；3.6.2 悄悄关掉 + **WARN**（「4.0 起会变成报错」） |
| 明说 `enable.idempotence=true` | 任一种 | **启动报错** `ConfigException` |

- 口诀：**没明说 → 让，悄悄关；明说了 → 报错。**
- 冲突只有三种，每种都有原因：`acks=1` 时 leader 一挂账就不可靠；`retries=0` 不重发、没东西可挡；在途 > 5 超出账本的 5 箱。
- 被关时，启动清单 `ProducerConfig values` 里显示 **`enable.idempotence = false`**。这一行和 `Idempotence will be disabled …` 都是 **INFO**，日志只收 WARN 以上时都看不到。

## 2. 我错过的点

| 题 | 我答的 | 应该是 |
|---|---|---|
| 预测 1 | 关幂等时也有编号、只记自己的流水号 | 两个号都是 -1，谁都不记。我答的是**开**幂等的样子 |
| 预测 2 | producerId 先说一样、后说不同 | 不同。编号在内存里，每次启动要新号 |
| 预测 3 | 回执超时，回调里会有失败 | 0 失败。超时就重发，重发成功回调就是成功 |
| 预测 4 | 不会 | 账本对号：下一号写、重复回成功、跳号拒 |
| 预测 5 | 只答出「回调看不出」 | 看日志 `WARN Sender … retrying`；开不开幂等日志一样 |
| 预测 6 | 不会 | 没明说就悄悄关 + INFO；明说了就报错 |
| 预测 7 | 「过期就不回调」，所以缺比失败多 | 每条必回调一次；失败 ≥ 缺 |
| 预测 8 | 结论对；理由「流水号记重试编号」 | 反了：内部重发带旧号，业务补发拿新号 |
| 预测 9 | 分不清 offset 和发送编号；以为关幂等时重发会因顺序被拒 | 关幂等不看顺序；offset 按写入先后编，乱的是它和发送顺序对不上 |
| 预测 10 | 在途 1 不会重复 | 会。回执超时这条路只要一箱就够 |
| 预测 11 | 开幂等也会乱序、会重复 | 都不会。自己第 3 问「拒收第 2 箱」已经否定了「会乱序」 |
| 自测 2(c) | 跳号被拒，「回给生产者失败」 | 回错误码、生产者重发，**回调是成功** |
| 自测 3 | 重复只说「超时重发」；以为 `acks=1` 会报错 | 能重复是因为幂等被**悄悄关了**；没明说不报错，只打 INFO |
| 自测 4 | 缺多少没思路；补发后「300 条全重复」 | 缺在 0～300；只有「写了但回执晚」的那部分重复 |
| 自测 5 | 倒序写成「箱内倒、箱序不变」；Y 只答有重复 | **整箱倒序、箱内不动**；Y 重复 12、乱序 0 |
| 自测 6 | 忘了 | 在途 1 只治乱序；幂等 + 在途 > 5 见要点 ⑤ |

通用的两条：

- **前后答案要对得上**：预测 2、预测 11 都是自相矛盾。写完回头读一遍。
- **理由要写**：预测 10、11 只写了结论；自测 3 的理由漏了「幂等被关」这一环。

讲评者（我）错过的：预测 9 的乱序原因先讲成「1 号退、2 号收」，由 E 组读回磁盘顺序才定下来；当时还推断「超时时只有第一箱写进去」，被实测推翻（路上几箱都写了）。注意被推翻的只是这个推论：「broker 对同一连接的请求一个做完再做下一个」本身和 E 组数据不矛盾，实验 7 的原型（在途 1 和 5 吞吐几乎一样）还支持它（11-20 更正）；还把 `ProducerConfig values` 当成 WARN 以上也能看到（其实是 INFO）。**推断要等实测核对。**

## 3. 结果速查

共同条件：kafka-clients 4.2.1，broker 4.3.1，1 个分区，不带 key，每条约 385 字节，`acks=all`，`linger.ms` 5，`retries` 不限。

| 运行 | 条件 | 回调失败 | 重复 | 乱序 | 缺 | 重试 WARN |
|---|---|---|---|---|---|---|
| `b-off` / `b-on` | 单节点，1000 条/秒 × 12 秒；回执晚 400 ms 持续 2 秒；超时 300 ms | 0 / 0 | **30** / **0** | 0 / 0 | 0 / 0 | 各 5 × `REQUEST_TIMED_OUT` |
| `d-off` / `d-on` | 同上，持续 3 秒，过期 1 秒 | **322** / **315** | 0 / 0 | 0 / 0 | **295** / **286** | 各 5 × `REQUEST_TIMED_OUT` |
| `e-off5` | 3 节点，2000 条/秒 × 20 秒，`linger.ms` 0，门每 0.2 秒开关；关幂等，在途 5 | 0 | **408** | **259** | 0 | 86 × NOT_ENOUGH_REPLICAS、55 × REQUEST_TIMED_OUT |
| `e-off1` | 同上，在途 1 | 0 | **58** | **0** | 0 | 41 × NOT_ENOUGH_REPLICAS、6 × REQUEST_TIMED_OUT |
| `e-on` | 同上，开幂等，在途 5 | 0 | **0** | **0** | 0 | 50 × NOT_ENOUGH_REPLICAS、41 × REQUEST_TIMED_OUT，无 OUT_OF_ORDER |

- E 组超时 WARN 按时间扎堆：`e-off5` 11 簇 × 每簇 5 行，`e-off1` 6 簇 × 1 行，说明一次超时作废路上全部箱子。
- 重复区域实测：5677～5691 先顺着写一遍，接着 5684～88、5681～83、5677～80 又倒着写一遍。

**A 组（`dump-log`，两个进程先后各发 30 条）**：

```
a-off  producerId    -1  epoch -1  baseSequence -1 ~ lastSequence -1   （所有箱子都是 -1）
a-on   producerId 17000  epoch  0  baseSequence  0 ~ lastSequence 11   ← 第 1 个进程
a-on   producerId 17001  epoch  0  baseSequence  0 ~ lastSequence  1   ← 第 2 个进程：新编号，流水号从 0 重来
```

**C 组（4.2.1 和 3.6.2 都跑）**：

| 配置 | 4.2.1 | 3.6.2 | 痕迹 |
|---|---|---|---|
| (a) 只写 `acks=1` | 关 | 关 | INFO `Idempotence will be disabled because acks is set to 1, not set to 'all'.` |
| (b) `acks=1` + `enable.idempotence=true` | 启动报错 | 启动报错 | `ConfigException: Must set acks to all in order to use the idempotent producer.` |
| (c) 只写 `retries=0` | 关 | 关 | INFO `Idempotence will be disabled because retries is set to 0.` |
| (d) 只写在途 6 | 启动报错 | 关 | 4.2.1 `ConfigException: … must be set to at most 5`；3.6.2 **WARN** `… in v4.0.0 and onward, this will become an error.` |

重复、缺的条数每次会变，只看有没有、哪个大。11-10 预演 3 轮和 11-19 正式 1 轮方向全部一致。

## 4. 连回生产

- **核对线上幂等实际开没开**：某发送服务 启动日志搜 `enable.idempotence =` 和 `Idempotence will be disabled`。两行都是 INFO，日志只收 WARN 以上时看不到，那就直接看配置推规则（写了 `acks=1` / `retries=0` / 在途 > 5、又没明说 → 关），或把 logger `org.apache.kafka.clients.producer.ProducerConfig` 临时调到 INFO。
- **看到 `Got error produce response … retrying` 别慌**：重发本身没问题，有没有变成重复看幂等开没开。这行可以当告警关键词，看网络、副本健康。
- **别为了顺序把在途改成 1**：开幂等时 5 就保证顺序；关幂等时改成 1 也挡不住重复。3.6.2 上把在途调到 5 以上，没明说幂等时会被悄悄关掉。
- **回调失败 ≠ 没写进去**：失败后补发、按失败数对账，都会算错。要不重，消息带业务唯一键（如订单号 + 事件类型），消费端 upsert 去重。
- **老客户端**：3.0 以前默认 `enable.idempotence=false`、`acks=1`，有老服务要单独核对。

## 5. 这次没测、别当结论的

- 指标 `record-retry-total` / `record-retry-rate`：脚本没打，只当知识点。
- `Disconnecting from node … due to request timeout`：是 INFO，实验日志只留 WARN，没看到；改用超时 WARN 扎堆核对。
- `min.insync.replicas` 切到 3 时，已写入、在等副本的请求为什么卡到超时、而不是立刻回错误：没查 broker 源码，只是观察。
- 「门在路上几箱之间切换的机会很小」：推断，没测概率。
- 明写 `enable.idempotence=true` + 在途 6 在 3.6.2 启动报错：来自 3.6.2 源码 `ProducerConfig`，没实测。
- A、B、D、E 组只跑了 4.2.1；3.6.2 只跑了 C 组。
- 多分区、事务（`transactional.id`）、broker 账本被清掉（`UNKNOWN_PRODUCER_ID`）：都没涉及。

## 6. 自测题与讲评（11-19）

结果：第 1 题对；第 2、3、5 题部分对；第 4、6 题由我讲。**建议过几天合上笔记重测第 3、4、5、6 题。**

没另说就是：kafka-clients 4.2.1，1 个分区，`acks=all`，`retries` 不限，在途 5，其他默认。

**1.** 一个服务开着幂等（默认），上午 10 点启动后往分区 0 发了 100 条，10 点 05 分重启，又发了 50 条。用 `kafka-dump-log` 看：重启前后两段箱子的 `producerId` 一样吗？重启后第一箱的 `baseSequence` 是几？如果这个服务关了幂等，这两个字段又是什么？

我的回答：不一样，重启后相当于两个实例；0；-1。

> **讲评**：全对 ✅，理由偏薄。补上为什么：编号只在进程内存里，重启后重新向 broker 要，拿到新号；新寄件人就是新账本，所以流水号从 0 开始。关幂等时两个字段（连同 `producerEpoch`）都是 -1。推论：重启前没拿到回执的消息，重启后再发，broker 认不出是重复。

**2.** 开着幂等。broker 上这个寄件人、这个分区的账本里，最近收下的 5 箱流水号是 0～4、5～9、10～14、15～19、20～24。下面三个箱子分别到达，broker 各怎么处理？回给生产者的是什么？（a）25～29；（b）10～14；（c）30～34（25～29 还没到）。

我的回答：（a）正常写入，回成功；（b）发现之前写过，不再写，回成功；（c）拒收，回给生产者失败。

> **讲评**：(a)(b) ✅，(c) 一半。
>
> - (a) 理由补一句：25 正好是 24 的下一号。(b) 回成功时带的是当初那箱的 offset。
> - (c) 拒收对，但回的是错误码 `OUT_OF_ORDER_SEQUENCE_NUMBER`，不是「失败」。生产者打一行 WARN、等 25～29 补上后重发，这次对上号就收下，**回调是成功**。broker 回错误码 ≠ 回调失败。

**3.** 线上一个服务（3.6.2，配置里写了 `acks=1`，没写 `enable.idempotence`）每天有几十行 `WARN Sender … retrying … Error: REQUEST_TIMED_OUT`，回调里没有失败。磁盘上可能有重复吗？你怎么确认幂等实际开没开，要搜哪一行，它是什么级别？

我的回答：可能重复，已经写入但超时没拿到回执，整箱重发；`acks` 不等于 all，有冲突会报错；INFO 级别。

> **讲评**：第 1 问结论 ✅、理由缺一环；第 2 问 ❌；第 3 问一半。
>
> - 第 1 问：「写了、回执超时、重发」开幂等时也会发生（`b-on` 同样 5 行超时 WARN，重复 0）。能重复是因为 `acks=1` 又没明说，**幂等被悄悄关了**，broker 不对号。
> - 第 2 问：不会报错。没明说就悄悄关、正常启动；明说了 `true` 才报错。
> - 第 3 问：要搜 `Idempotence will be disabled because acks is set to 1` 和 `ProducerConfig values` 里的 `enable.idempotence = false`，两行都是 INFO。日志只收 WARN 以上时，看配置推规则。

**4.** 开着幂等，`delivery.timeout.ms` 2 分钟。一次网络故障后，回调里有 300 条 `TimeoutException`。磁盘上缺的可能是多少（给个范围）？为什么？如果业务代码对这 300 条每条再 `send()` 一次，磁盘上会怎样？

我的回答：第 1 问没有思路；第 2 问：这 300 条重复，因为重新 send 等于新消息，幂等只管自动重试。

> **讲评**：第 1 问由我讲；第 2 问理由 ✅、结论说多了。
>
> - 第 1 问：**0～300**。缺的消息拿不到成功回执，只能过期，所以缺的都在这 300 条里（≤ 300）；300 条里又有「写进去了、回执超过 2 分钟才到」的，所以可能一条不缺（≥ 0）。断在去程就缺得多，断在回程就缺得少。实测 315 失败缺 286。
> - 第 2 问：真缺的被补上，不算重复；只有「写了但回执晚」的那部分重复，重复 = 300 − 原来缺的。补发的消息写在后面，顺序也和发送顺序对不上。

**5.** 关着幂等，在途 5，每箱 3 条。路上依次有 4 箱：A（发送编号 1～3）、B（4～6）、C（7～9）、D（10～12），之前的都已写好。分两种情况，写出磁盘上发送编号的先后顺序，并说出有没有重复、有没有乱序：（X）四箱都被 `NOT_ENOUGH_REPLICAS` 退回（没写），随后门开了，生产者把它们重发成功；（Y）四箱都已写进 broker，但回执全部超时（`REQUEST_TIMED_OUT`），生产者断开重发，重发全部写入。

我的回答：X：A 3～1、B 6～4、C 9～7、D 12～10，倒着发，没有重复、乱序；Y：有重复。

> **讲评**：X 结论 ✅、顺序倒错了层次；Y 只答一半。
>
> - X：倒的是**箱子的先后**，箱子里面不动。A 先塞回队头，D 最后塞、排第一。磁盘顺序 **10 11 12 ｜ 7 8 9 ｜ 4 5 6 ｜ 1 2 3**，不重复，乱序 9 条。
> - Y：**1～12 ｜ 10 11 12 ｜ 7 8 9 ｜ 4 5 6 ｜ 1 2 3**，重复 12 条；乱序 0，因为乱序只看第一次出现，第一份是顺的。

**6.** 同事说：「关着幂等也没事，把 `max.in.flight.requests.per.connection` 改成 1 就不重不乱了。」这句话哪里对、哪里不对？如果改为开幂等、把在途改成 6，4.2.1 和 3.6.2 各会怎样？

我的回答：忘记了。

> **讲评**：由我讲。
>
> - 第 1 问：不乱对（路上只有 1 箱，没东西可倒，`e-off1` 乱序 0）；不重错（回执超时只要一箱就会重复，`e-off1` 重复 58），还降吞吐。正确做法：开幂等、在途保持 5。
> - 第 2 问：上限 5 是因为账本只记 5 箱。没明说幂等（靠默认）+ 在途 6：4.2.1 启动报错，3.6.2 悄悄关掉 + WARN（都是 C 组实测）；明写 `true` + 在途 6：两个版本都启动报错（3.6.2 来自源码，没实测）。最危险的是 3.6.2 没明说那一格：照常启动、照常发，幂等却关了。

## 7. 材料在哪

- 脚本：`experiments/guided/e1-7-idempotence.sh`（运行名 `a-off` … `e-on`、`clean`）；`bin/lab check` 读回核对，`bin/lab flip` 来回切 topic 配置。
- 运行日志：`notes/data/e1-7-guided-*.log`（11-19，提交 9e7b127）；E 组磁盘顺序和超时 WARN 簇 `e1-7-guided-e-order.txt`；三轮预演 `e1-7-guided-rehearsal.txt`。
- 客户端源码（4.2.1）：重发排队 `RecordAccumulator.reenqueue`（关幂等插队头、开幂等按流水号插回）；超时作废 `NetworkClient.cancelInFlightRequests`（最早的先处理）；跳号重试 `TransactionManager.canRetry`。
- 怎么跑（先 `docker ps`，在 `caffeinate -is bash` 里跑）：

  ```bash
  # 在仓库根目录运行
  for r in a-off a-on b-off b-on c d-off d-on; do experiments/guided/e1-7-idempotence.sh $r; done   # 单节点，每个约 20 秒
  # 切 3 节点（bootcamp 的 compose 目录已不在，容器还在，直接切）
  docker stop bootcamp-kafka bootcamp-kafka-ui && docker start bootcamp-kafka-1 bootcamp-kafka-2 bootcamp-kafka-3
  for r in e-off5 e-off1 e-on; do experiments/guided/e1-7-idempotence.sh $r; done   # 每个约 40 秒，脚本自己停/起 kafka-3
  experiments/guided/e1-7-idempotence.sh clean
  docker stop bootcamp-kafka-1 bootcamp-kafka-2 bootcamp-kafka-3 && docker start bootcamp-kafka bootcamp-kafka-ui
  experiments/guided/e1-7-idempotence.sh clean
  ```
