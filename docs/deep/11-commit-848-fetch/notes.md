# 深度实验 11：提交被拒、新版 rebalance 协议、fetch 参数（E2.6 / E2.7 / E2.8）

**状态**：11-29 完成，3 轮预演。第 1 轮 02:40 跑；第 2 轮跑到一半被 Claude 退出打断，第 2–3 轮和 E2.8 的 3 轮在 12:00 重跑。范围由用户定：

- E2.6：被拒的迟到提交，以及「抓住 `CommitFailedException` 再提一次」（盲目重提）。classic 和 848 各跑一遍，共 4 个运行。
- E2.7：KIP-848（`group.protocol=consumer`）。基础观察，加上实验 8 的风暴、实验 9 的滚动重启在 848 下各重跑一遍；不做 classic→848 在线迁移。
- E2.8：`max.poll.records` 切片，以及 `fetch.min.bytes` × `fetch.max.wait.ms`；不做 `max.partition.fetch.bytes`。串行跑，不和别的实验并行。

预测、要点、自测题由 Claude 代答（用户只看结论），**和实验 7–10 一样，掌握程度没检验过，过几天合上答案自己答一遍。**

## 对应的生产

- **E2.6**：批量消费服务 是 kafka-clients 3.2.3、spring-kafka 2.9.13，批量监听 + `AckMode.MANUAL_IMMEDIATE`（一批处理完提交一次）。「提交失败不重试」修复 把 `CommitFailedException` 标成不可重试，recoverer 打 WARN「skip DLT and rely on redelivery」后跳过，靠重投。实验 9 已经看到：一批超过 `max.poll.interval.ms` 时，这次提交被拒、同一批重做。这课回答另一半：**为什么不能「抓住异常再提一次」**。
- **E2.7**：**生产现在用不上**。新协议要客户端 ≥ 4.0、broker ≥ 4.0；批量消费服务 是 3.2.3，其他作业是 3.6.2，生产 broker 版本没记录（要用前先查）。这课学的是「升级之后会变成什么样」，重点对照实验 8（rebalance 风暴）和实验 9（滚动发布）。
- **E2.8**：实验 8 的治本办法是「`max.poll.records × 每条耗时 < max.poll.interval.ms`」，也就是调小 `max.poll.records`。这课看调小它会不会多出网络请求。`fetch.min.bytes` / `fetch.max.wait.ms` 是「省请求」和「延迟」之间的取舍，大流量的 Flink 源表会碰到。

> 几个词：
>
> - **迟到提交**：成员已经被踢出组（poll 超时、session 超时），分区早被别人接手，它手上那一批做完了才去提交。
> - **`CommitFailedException`**：提交被拒。classic 下由客户端自己判断（「不在一个活跃的组里」），请求根本不发出去；848 下发给 broker，broker 回 `UNKNOWN_MEMBER_ID`，客户端再抛这个异常（实测，见 A 组）。
> - **盲目重提**（实验里的 `--recommit=blind`）：把被拒的位点留着，`poll()` 重新入组后再提一次，一直提到成功；**不看自己现在还拥不拥有这个分区**。安全的做法要先查「这个分区还是我的吗」，spring-kafka 2.8 的 `commitsDuringRebalance` 就会查。
> - **generation / member epoch**：classic 的组每 rebalance 一次，generation 加 1，提交时带上，broker 用它挡住旧成员。848 没有 generation，每个成员有自己的 **member epoch**，组有 **group epoch**（目标分配每变一次加 1）和 **target assignment epoch**（目标分配算到哪一版）。`consumer.groupMetadata().generationId()` 在 848 下返回的是 member epoch。
> - **KIP-848 / consumer 协议**：broker 算分配（默认 `uniform`，也可选 `range`）。成员只发心跳 `ConsumerGroupHeartbeat`，从心跳回应里拿到「你该拥有哪些分区」，自己让出、接手，叫 **reconcile**。没有 JoinGroup / SyncGroup，没有「全组一起停下来」的那一刻。
> - **心跳间隔、session**：848 下由 broker 定（`group.consumer.heartbeat.interval.ms` 5 s、`group.consumer.session.timeout.ms` 45 s），可以按组改，但不能低于 broker 下限（`min` 也是 5 s / 45 s）。客户端配了 `session.timeout.ms`、`heartbeat.interval.ms`、`partition.assignment.strategy` 会**起不来**（实测，见 B 组）。
> - **FENCED**：848 下成员被 broker 判为过期（session 超时，或没在规定时间内让出该让的分区），手上**所有**分区按 lost 处理（不调 revoked、不能提交），用 epoch 0 重新入组。
> - **fetch 请求和 `poll()`**：消费者后台向 broker 发 fetch 请求，一次最多取每个分区 `max.partition.fetch.bytes`（默认 1 MB）、总共 `fetch.max.bytes`（默认 50 MB），放进缓冲区。`poll()` 从缓冲区里切 `max.poll.records` 条给你。
> - **`fetch.min.bytes` / `fetch.max.wait.ms`**：broker 攒够 `fetch.min.bytes`（默认 1 字节）才回，最多等 `fetch.max.wait.ms`（默认 500 ms）。
> - **端到端延迟**：处理完的时刻 − 记录的 CreateTime（生产者打的时间戳；生产者、消费者在同一台机器上，时钟一致）。

## 怎么做

kafka-clients 4.2.1，broker 4.3.1 单节点。实验 8、9 的程序（`LabConsumer`）加了三样：`--recommit=blind`；`--metrics-ms`（每秒一行 fetch 请求数、字节、`poll()` 次数、端到端延迟）；探针打出 848 的 group epoch。

**A. 提交被拒与盲目重提（E2.6，4 个运行）**：1 个分区，先写 600 条，之后不再写（分区空闲）。

- A（成员 z-1）：每条 200 ms，`max.poll.records` 200，一批 40 s；`max.poll.interval.ms` 15 s；一批提交一次（批量消费服务 的方式）。
- A 开始处理后起 B（成员 b-1）：每条 5 ms，每批 50 条，也是一批提交一次。
- 第 15 s（848 下最多再晚一个 5 s 心跳），A poll 超时离组，B 接手 p0；B 约 3.5 s 处理完 600 条、提交 600，然后闲着。第 40 s A 做完这一批，提交 200。
- f-*：被拒就丢掉（批量消费服务 现在的做法）。r-*：盲目重提。重提成功（f-* 是失败后 0.5 s）再过 3 s，`kill -9` B，看 A 接手时从哪开始。
- classic：session 6 s、心跳 2 s。848：broker 默认 45 s / 5 s，所以 A 要等约 45 s 才接手。

**B. KIP-848（E2.7）**：

- 基础（1 个运行）：三个 classic 配置会不会被拒；按组改 session / 心跳能不能低于下限；同一个 6 分区 topic 上一个 classic 组（range）、一个 848 组，各 2 个成员，`kafka-consumer-groups.sh --describe` 对比；第 35 s 各加第 3 个成员，看谁停；客户端日志写什么；broker 有没有对 classic 打弃用日志（KIP-1274）。
- 风暴（3 个运行，实验 8 的条件）：2 分区、2 个 JVM × 3 成员、积压 600 条、每条 400 ms、`max.poll.records` 500、`max.poll.interval.ms` 30 s、每条提交。k-s-sleep、k-s-none 对应实验 8 的 s-sleep、s-none（错开起跑，退避睡 0.5 s / 不重试）；k-b-sleep5 对应 b-sleep5（同时起跑，睡 5 s）。实验 8 的 classic 心跳 3 s、session 45 s 没缩，跟 848 的默认值接近，所以直接拿实验 8 的数据对照，不重跑 classic。
- 滚动重启（7 个运行，实验 9 的条件）：6 分区、a、b 两个 JVM × 2 成员、每秒 15 条、每条 100 ms、每条提交、`max.poll.interval.ms` 60 s，先重启 a 再重启 b，停机 3 s。实验 9 把心跳缩到 300 ms、session 12 s，848 做不到，所以 classic 也用默认值（45 s / 3 s）重跑对照：d-range-def、d-coop-def、d-848（平稳）；d-range-busy-def、d-coop-busy-def、d-848-busy（先积压 12000 条，每批 200 条 = 20 s）；s-848（静态成员，对照实验 9 的 s-range）。

**C. fetch 参数（E2.8，8 个运行，串行）**：1 个成员，3 分区，每条约 1 KB、不压缩，自动提交。

- 切片（s-500 / s-50 / s-5）：先写 60000 条（约 58 MB），处理不耗时，读完为止。只改 `max.poll.records`。
- 低流量（每秒 10 条，70 s，前 10 s 热身不算）：l-default（`fetch.min.bytes` 1、`fetch.max.wait.ms` 500）、l-min64k（64 KB、500 ms）、l-min64k-w100（64 KB、100 ms）。
- 高流量（每秒 5000 条，约 5 MB/s）：h-default、h-min64k。

每个运行 3 轮。A、B 每轮三条线并行（A + 基础 / 风暴 / 滚动），轮与轮串行；C 在最后单独跑。

## 预测（Claude 代答，开跑前的推断；✓ 对、✗ 错、△ 一半）

**A 组**

1. ✓ f-classic、f-848：A 的迟到提交被拒（`CommitFailedException`），书签不动，B 死后 A 从 600 接手，重放 0。
2. ✓ r-classic：A 重新入组后，broker 只查 generation 和 member id，不查分区归属，所以**重提会被接受**，书签从 600 退回 200；B 闲着、不会再提交，书签就一直停在 200；B 一死，A 接手时重放 400 条。
3. ✗ r-848：848 的提交带 member epoch，我以为 broker 会顺便查「这个分区是不是分给你的」，所以**会被拒**。（实际：被接受了，书签同样退到 200。）

**B 组**

4. ✗ 三个 classic 配置在 848 下「被忽略」（设计稿原文）。（实际：`ConfigException`，消费者起不来。）
5. ✗ 按组把 session 调到 12 s：可以。（实际：低于 broker 下限 45 s 被拒。）
6. △ 加第 3 个成员：classic（eager range）所有人先交出全部分区，约 1 s 后各拿新的；848 只有要搬的分区停，新成员几乎马上拿到。（实际：classic 0.5 s 就完了；848 只停要搬的两个分区，对，但新成员**约 5 s 后**才拿到。）
7. ✗ broker 对 classic 组打弃用日志（设计稿原文，KIP-1274）。（实际：3 轮都没有。）
8. ✗ 风暴：848 不会锁住，比 classic 快；poll 超时、每次重复 1 条照旧。（实际：不锁、超时和重复照旧都对，但**更慢**：155–162 s 对实验 8 的 124 s。）
9. △ 滚动重启（平稳）：848 只停重启那台的分区，停的时间 ≈ 停机 3 s + 入组 + 一个心跳（≤ 5 s）。classic range 每次重启全组停。（实际：848 那台停 2.8–4.1 s，对；classic 默认值下另一台也只停 0.4–0.9 s，不明显。）
10. ✗ 滚动重启（积压）：848 也要等原主人做完手上那一批（20 s）才让出，但只要一轮，比 cooperative 好。（实际：**最糟的一种**。让出要等两次 `poll()`，到 60 s 还没到位就被 FENCED，丢掉全部分区再来；组 66–122 s 才稳定，classic 3–6 s。）

**C 组**

11. ✓ 切片：fetch 请求数只和字节数有关，`max.poll.records` 500 / 50 / 5 一样多；`poll()` 次数按 60000 ÷ `max.poll.records` 涨。
12. ✓ 低流量默认值：有数据就回，延迟几毫秒，每秒 fetch 次数 ≈ 记录数。
13. ✓ 低流量 `fetch.min.bytes` 64 KB：攒不够，每次等满 500 ms 才回，平均约 250 ms、最大约 500 ms，fetch 每秒约 2 次；改成等 100 ms，延迟约 50 ms、fetch 每秒约 10 次。
14. △ 高流量：64 KB 很快攒够，请求数下降，延迟几乎不变。（实际：请求降 2/3，对；但 p50 4 → 10 ms、p99 8–11 → 20–37 ms，停写后的尾巴等满 500 ms。）

## 1. 六条要点

**① 迟到提交两种协议都拒；盲目重提两种协议都收，书签倒退**

- f-classic、f-848（3/3）：A 的批量提交 200 被拒。classic 是客户端自己拒（「not part of an active group」）；848 发到 broker，回 `UNKNOWN_MEMBER_ID`。书签停在 B 提交的 600，B 被杀后 A 从 600 接手，重放 0。代价只有实验 9 已经看到的那份：A 做过的 0–199 被 B 重做了一遍。
- r-classic（3/3）：A 先被 `RebalanceInProgressException` 挡 4 次，**第 5 次、约 510 ms 后成功**（generation 3）。r-848（3/3）：**第 1 次、约 110 ms 就成功**（member epoch 5）。两种协议下，A 成功那一刻手上的分区都是 `[]`。
- 书签在 42.0–42.4 s 从 600 退到 200，之后一直停在 200：B 已经做完，不会再提交把它盖回去。B 被杀后 A 从 200 接手，**要把 200–599 这 400 条再做一遍**。实验在接手后 3 s 就结束了，实际只看到 16 条重复，400 是按起点算出来的。
- broker 只查「你是不是组里当前的成员、generation / epoch 对不对」，**不查「这个分区现在归不归你」**。所以客户端和 broker 都挡不住盲目重提。

**② 848 下心跳和 session 由 broker 说了算，最快也要 45 s 才发现死掉的成员**

- 客户端配 `session.timeout.ms`、`heartbeat.interval.ms`、`partition.assignment.strategy` 中任何一个，都是 `ConfigException`，消费者起不来（3/3）。
- 按组改：session 12 s、心跳 1 s 都被拒（`InvalidConfigurationException`，低于 `group.consumer.min.*` 45 s / 5 s）；session 50 s 可以。
- 后果：E2.6 里 `kill -9` B 之后，classic（session 6 s）约 5 s 接手，848 要 **41–47 s**。
- broker 日志 3 轮都没有提到 classic 协议（KIP-1274 的弃用日志这个版本没打）。classic 和 848 组可以在同一个 broker 上共存。

**③ 848 没有「全组停下」，但每次换手都要等：等下一个心跳，还要等原主人下一次 `poll()`**

- 加第 3 个成员（3/3）：classic eager range 6 个分区全部交出，0.5 s 内全部分完。848 只动了 p2、p5 两个分区，其余 4 个一直在处理；但收回发生在新成员入组后约 4.5 s，新成员拿到是在约 5 s 后，也就是下一个心跳。
- 848 起步时，第一个心跳到的成员先拿走全部 6 个分区，过一个心跳交出一半，约 11 s 才两人均分（3/3）。
- 平稳滚动重启：d-848 重启那台的分区停 2.8–4.1 s，classic 默认值（d-range-def、d-coop-def）是 0.8–3.1 s。848 的组「不在 Stable」38 s，classic 是 9–18 s。新进程等 5–10 s 才拿到第一个分区。
- 848 下 poll 超时**不准时**：`max.poll.interval.ms` 15 s，6 次里 5 次是上次 `poll()` 后约 20.5 s 才离组，1 次 15.7 s；classic 3/3 都是 15 s 准时（E2.6 里 B 接手 p0 的时刻：classic 16.2–17.4 s，848 多为 21.8–21.9 s）。原因没查（猜是后台线程按 5 s 心跳的节奏才检查）。
- 静态成员 s-848：组一直 4 人，重启那台的分区停 3.9–4.1 s，不重复，跟实验 9 的 s-range 一样好用。

**④ 风暴：848 不锁了，但没变快；超时和重复一次没少**

- 3 个运行 × 3 轮：poll 超时都是 8 次，重复 7–8 条，提交失败 7–8 次，**跟实验 8 一样**；没有出现「一代只有 4–5 人」的锁定，848 本来就没有「全组等所有人重新报到」。
- 用时（从开始处理到全部提交）：k-s-sleep 158–162 s、k-s-none 155–160 s，实验 8 是 124 s；k-b-sleep5 134–136 s，实验 8 是 124–125 s。
- 错开起跑慢在开头：m1 的 3 个成员先入组，第一个心跳到的那个拿走两个分区，从 p1 取了一批（500 条 × 400 ms = 200 s）开始做。p0 要等它下一次 `poll()` 才能交出去，而下一次 `poll()` 要等 poll 超时（30 s）之后。**p0 前 32–38 s 一条都没处理（3/3）**，这就是多出来的 30 多秒。
- 同时起跑（起跑门 8 s，门开前只入组不取数）：两个分区 12 s 同时开始，只比实验 8 慢约 10 s，是 8 次换手各等 1–5 s 心跳累出来的。
- 结论：848 去掉了「锁」，去不掉「一批超过 interval」本身。治本还是 `max.poll.records × 每条耗时 < max.poll.interval.ms`。

**⑤ 积压 + 长批：848 让出分区要等两次 `poll()`，超过 `max.poll.interval.ms` 就被 FENCED，最糟**

- 条件：每批 200 条 × 100 ms = 20 s，`max.poll.interval.ms` 60 s。classic 下这批时间是安全的。
- r2 b-1 的日志（运行时间轴）：32.8 s 收到新目标（要交出 p4），进入 RECONCILING。53.7 s 做完一批、调 `poll()`，这时才开始收回（`Revoking … [p4]`），但这次 `poll()` 又拿回 200 条。74.8 s 下一次 `poll()` 才真正调 revoked 回调。92.8 s 还没到目标分配，**被 FENCED**，手上 p2、p3 一起按 lost 处理，不能提交，重新入组，又是新一轮。
- 所有能算出时长的 FENCED，都是进入 RECONCILING 后**整 60.0 s**（r1、r2、r3 都是），正好等于 `max.poll.interval.ms`。848 下让出分区的时限（rebalance timeout）就是它。
- 3 轮：FENCED 2 / 7 / 1 次；新进程起来后组 66–122 s 才稳定（r2 两次都等到脚本 120 s 上限），classic busy-def 3–6 s。「不在 Stable」158–284 s，classic 11–17 s。重复 2 / 10 / 1 条，classic 0。r2 新进程空等约 65 s 才拿到第一个分区。
- classic 在积压下也要等每个成员下一次 `poll()` 才能完成 rebalance，所以停多久取决于重启时别人那一批还剩多少：这次 4.6–6.4 s，有一次 21.2 s，正好一整批。区别在于 classic 只要等一次，也不会因此被踢。

**⑥ fetch：`max.poll.records` 只是从缓冲里切，不多发请求；`fetch.min.bytes` 只在流量大时省请求，代价是延迟**

- 切片（3/3）：`max.poll.records` 500 / 50 / 5，fetch 请求都是 24–25 次，每次约 2.3 MB；`poll()` 162 / 1240 / 12038 次。读完 60000 条都约 1 s（指标每秒一行，分不出快慢）。
- 低流量 10 条/s：默认值每秒 10 次 fetch、每次 1 条，端到端 p50 8–10 ms、p99 18 ms。`fetch.min.bytes` 64 KB：每秒 2 次、每次 5 条，平均 262–264 ms、p99 516–519 ms。64 KB + 等 100 ms：每秒 9.6–9.8 次，**一次没省**，延迟却是默认值的 6 倍（平均 58–63 ms、p99 115–123 ms）。等待时间比记录间隔短，就攒不起来。
- 高流量 5000 条/s：默认值每秒 180–182 次 fetch、每次 27 条，p50 4 ms、p99 8–11 ms。64 KB：每秒 61 次（**少 2/3**）、每次 82 条，p50 10–11 ms、p99 20–37 ms。最大 503–506 ms（3/3），都出现在生产者停写之后，剩下的尾巴不到 64 KB，只能等满 500 ms。
- `fetch-latency-avg` 包含 broker 那边的等待：10 条/s 时是 108 ms（两条记录的间隔），64 KB 时是 503 ms（等满 `fetch.max.wait.ms`）。这个指标高**不代表网络慢**，空闲 topic 上它本来就高。

## 2. 我错过的点

- 预测 3：以为 848 带 member epoch 就会查分区归属。实际只查 epoch，盲目重提照样成功，比 classic 还快（1 次 vs 5 次）。
- 预测 4、5、7：照着设计稿写「配置被忽略」「可以按组改到 12 s」「会打弃用日志」，三条都错。设计稿那一行已经改正。
- 预测 8：只想到「848 没有全组等报到，所以不锁、更快」，没想到**换手要等原主人的下一次 `poll()`**。原主人正卡在一个长批里，这个等待就是一整个 poll 超时。848 起步时第一个成员拿走全部分区，这一点也没想到。
- 预测 10：以为 848 积压时「等一批、一轮就好」。实际是让出要两次 `poll()`，而且整个 reconcile 有 `max.poll.interval.ms` 的时限，超了就 FENCED、丢全部分区，越重启越乱。这是这课最重要的发现。
- 预测 14：以为大流量下 64 KB「延迟几乎不变」。p50 翻 2.5 倍、p99 翻 2–4 倍；停写的尾巴等满 500 ms。
- 848 下 poll 超时比配置晚最多约 5 s（见要点 ③）。
- 848 下 poll 超时之后，4.2.1 的 `poll()` 会抛 `IllegalStateException: No current assignment for partition`（缓冲里还留着被收回分区的数据）。程序原来没接住，线程直接死了；现在像 spring 容器一样记一行再接着 `poll()`，第二次就正常了。3 轮里只出现过 1 次（风暴 r2 k-s-none）。
- 第一版 A 组的场景设计错了：B 的书签当时还在 A 后面（150 < 200），看不出倒退；改成 B 先做完、闲着，再看 A 的重提。
- 848 组的探针不能照搬 classic 的判断：「Stable 4 人」可能是一个人拿着全部分区。滚动脚本改成还要求 N 个不同的主人才算稳定。

## 3. 结果速查

**A. 提交被拒与盲目重提**（3 轮完全一致）

| 运行 | 迟到提交 | 重提 | 书签 | B 死后 A 从哪接手 | 接手用时 |
|---|---|---|---|---|---|
| f-classic | 被拒（客户端：不在活跃组里） | 不重提 | 600 不动 | 600，重放 0 | 约 5 s |
| r-classic | 被拒 | 5 次 / 约 510 ms 成功，gen 3，own `[]` | **600 → 200** | 200，要重放 400 | 约 5 s |
| f-848 | 被拒（broker：`UNKNOWN_MEMBER_ID`） | 不重提 | 600 不动 | 600，重放 0 | 41–47 s |
| r-848 | 被拒 | 1 次 / 约 110 ms 成功，epoch 5，own `[]` | **600 → 200** | 200，要重放 400 | 41–47 s |

**B. 848 基础**（3 轮一致）

| 项 | 结果 |
|---|---|
| 客户端配 session / 心跳 / 分配器 | `ConfigException`，起不来 |
| 按组改 session 12 s / 心跳 1 s | 被拒（低于 broker 下限 45 s / 5 s）；50 s 可以 |
| broker 默认 | 心跳 5 s、session 45 s（min 同，max session 60 s）；分配器 `[uniform, range]`；`migration.policy` bidirectional |
| 2 人起步 | 第一个人先拿全部 6 个，约 11 s 才均分 |
| 加第 3 人 | classic：全部交出，0.5 s 内分完；848：只动 2 个分区，新人约 5 s 后拿到 |
| classic 弃用日志 | 没有 |

**B. 风暴**（对照实验 8 的 classic）

| 运行 | 锁 | poll 超时 / 重复 | 用时（从开始处理） | 实验 8 |
|---|---|---|---|---|
| k-s-sleep | 0/3 | 8 / 7–8 | 158–162 s | s-sleep：3/3 锁，124 s |
| k-s-none | 0/3 | 8 / 8 | 155–160 s | s-none：2/3 锁，124–132 s |
| k-b-sleep5 | 0/3 | 8 / 8 | 134–136 s | b-sleep5：3/3 锁，124–125 s |

错开起跑时 p0 前 32–38 s 没人处理（3/3）。

**B. 滚动重启**（这次的 classic 也用默认 45 s / 3 s；3 轮范围）

| 运行 | 重启那台的分区停 | 另一台停 | 不在 Stable | FENCED | 重复 |
|---|---|---|---|---|---|
| d-range-def | 0.8–3.1 s | 0.4–0.9 s | 9–10 s | – | 0 |
| d-coop-def | 0.8–3.0 s | 0.6–3.2 s | 12–18 s | – | 0–4 |
| d-848 | 2.8–4.1 s | 0.7–1.3 s | 38 s | 0 | 0 |
| s-848（静态） | 3.9–4.1 s | 0.3–0.9 s | 17–18 s，一直 4 人 | 0 | 0 |
| d-range-busy-def | 4.6–6.4 s | 0.2 s | 11–15 s | – | 0 |
| d-coop-busy-def | 4.7–6.4 s（r1 一次 21.2 s） | 0.2 s | 11–17 s | – | 0 |
| d-848-busy | 3.8–135 s，乱 | 0.2–1.1 s | **158–284 s** | **2 / 7 / 1** | 2 / 10 / 1 |

d-848-busy：新进程起来到组稳定 66–122 s（r2 两次都撞脚本 120 s 上限）；r3 开跑前光起步就花了约 40 s，基线不能比。积压时单个分区本来就有约 20 s 的轮换空档，所以 busy 行「停」用的是那组分区一条都没处理的最长时间。

**C. fetch 参数**（3 轮一致）

| 运行 | fetch 请求 | 每次 fetch | `poll()` | 端到端延迟 |
|---|---|---|---|---|
| s-500 / s-50 / s-5 | 24–25 次（总） | 约 2.3 MB | 162 / 1240 / 12038 次 | 读完约 1 s |
| l-default | 10 次/s | 1 条 | 12–13 次/s | p50 8–10 ms，p99 18 ms |
| l-min64k | 2 次/s | 5 条 | 10 次/s | 平均 262–264 ms，p99 516–519 ms |
| l-min64k-w100 | 9.6–9.8 次/s | 1 条 | 16–17 次/s | 平均 58–63 ms，p99 115–123 ms |
| h-default | 180–182 次/s | 27 条 | 同 fetch | p50 4 ms，p99 8–11 ms |
| h-min64k | 61 次/s | 82 条 | 同 fetch | p50 10–11 ms，p99 20–37 ms，最大 503–506 ms（停写后） |

`fetch-latency-avg`：s-* 122–137 ms，l-default 108 ms，l-min64k 503 ms，l-min64k-w100 102 ms，h-default 6 ms，h-min64k 18 ms。

## 4. 连回生产

- **批量消费服务 现在「`CommitFailedException` 跳过、靠重投」是对的，别改成「抓住再提一次」。** 客户端和 broker 都不会拦，书签会被拉回别人已经提交过的位置。只要接手的那个人之后不再提交（分区空闲、或它也正好挂了），下一次重启就把这一段整个重做。如果确实要补提，先查 `consumer.assignment()` 里还有没有这个分区；这个实验里 A 重提时手上是 `[]`，一查就会放弃。spring-kafka 2.8 的 `commitsDuringRebalance` 就是这么查的。
- **升级到 848（客户端 ≥ 4.0 + broker ≥ 4.0 + `group.protocol=consumer`）前要做的三件事：**
  1. 把配置里的 `session.timeout.ms`、`heartbeat.interval.ms`、`partition.assignment.strategy` 删干净（spring 的 yaml、`ConsumerConfig` 都查），否则起不来。
  2. 接受「死掉的成员至少 45 s 才被发现」；要更快只能改 broker 的 `group.consumer.min.session.timeout.ms`。
  3. **批量监听的长批会变得更危险。** 848 下让出一个分区要等两次 `poll()`，整个 reconcile 要在 `max.poll.interval.ms` 内完成，否则 FENCED、丢全部分区、重做。经验值：一批的耗时要远小于 interval 的一半（这次 20 s / 60 s 已经出事）。classic 下没事的配置，换到 848 可能出事。
- **848 治不了 rebalance 风暴本身**：它去掉了「全组等报到」的锁，但 poll 超时、重复、提交失败一样多，这次还更慢。治本还是调小 `max.poll.records`。
- **调小 `max.poll.records` 不用担心网络开销**：fetch 请求数不变，多的只是 `poll()` 调用（本地内存操作）。
- **`fetch.min.bytes` 只对大流量的 topic 有意义**：5 MB/s 下设 64 KB，请求少 2/3，p99 从约 10 ms 涨到 20–37 ms。低流量 topic 上设它什么都省不下，只会把延迟拉到接近 `fetch.max.wait.ms`。Flink 的 Kafka source 也有这两个参数（作为 consumer 属性传进去），道理一样。
- **监控上的 `fetch-latency-avg` 不能当网络延迟看**：它包含 broker 等数据的时间，空闲 topic 上 100–500 ms 是正常的。

## 5. 这次没测、别当结论的

- spring-kafka 本体没跑；「盲目重提」是 `LabConsumer` 仿写的一种错误做法，spring 自己不会这样重提 `CommitFailedException`。
- classic→848 在线迁移（混合组）、`max.partition.fetch.bytes`、3.6.2 都没跑（用户没选；3.6.2 不支持 848）。
- 848 只在 kafka-clients 4.2.1 + broker 4.3.1、单 broker 上看过。fetch 都在本机，没有网络往返；不压缩。
- 「848 让出分区的时限 = `max.poll.interval.ms`」只在 60 s 这一个值上看到（FENCED 都在进入 RECONCILING 后 60.0 s），没换别的值验证。
- 848 下 poll 超时晚到约 20 s 的原因没查。
- d-848-busy 的 10 次 FENCED 里，7 次是 RECONCILING → FENCED（都在 60.0 s），r2 另有 3 次是 STABLE → FENCED（a-1、a-2 同一时刻，b-2 一次），原因没查（可能是 session 超时或 epoch 对不上）。
- 实验 9 的 d-coop-busy（缩小的心跳和 session）停 48–64 s，这次 d-coop-busy-def（默认值）只停 5–6 s。差在哪没查，可能只是重启时别人那一批还剩多少的相位不同。
- 风暴、滚动和实验 8、9 不是同一时间、同一负载跑的：这次每轮三条线并行，第 1 轮 02:40、第 2–3 轮 12:00。跟实验 8、9 的对比是跨条件的。同一轮里 classic `*-def` 和 848 的对比才是同条件的。
- 风暴和滚动报告里的「rebalance 0 次」「generation -→-」「分区换主人」是给 classic 写的，848 下不可靠；848 看 group epoch 和时间线。
- d-848 的「不在 Stable」38 s 里，起步均分约占 10 s，两次重启各约 14 s。

## 6. 自测题与参考答案（11-29，Claude 代答，详细答案折叠）

**1.** 一个成员一批做了 40 s，`max.poll.interval.ms` 15 s。它做完去提交，被拒了。classic 和 848 下，这个「被拒」分别是谁判断的？异常里说什么？

我的回答（Claude 代答）：classic 是客户端自己判断，没发请求；848 是 broker 回 `UNKNOWN_MEMBER_ID`。都抛 `CommitFailedException`。

<details><summary>参考答案</summary>

- classic：客户端发现自己已经不在活跃的组里（poll 超时时已主动离组），直接抛 `CommitFailedException: … not part of an active group …`，请求不发。
- 848：请求发到 broker，broker 回 `UNKNOWN_MEMBER_ID`，客户端抛 `CommitFailedException: OffsetCommit failed with unknown member ID`。
- 两种都没改书签。

</details>

**2.** 接上题，程序抓住异常，等 `poll()` 重新入组后再提一次同一个位点（200），一直提到成功。这时分区已经被 B 处理完并提交到 600。会怎样？classic 和 848 有区别吗？

我的回答（Claude 代答）：两种都会成功，书签退回 200；B 不再提交就一直停在 200，之后谁接手都要重做 400 条。848 更快成功。

<details><summary>参考答案</summary>

- classic：先被 `RebalanceInProgressException` 挡几次，重新入组后（generation 3）第 5 次、约 510 ms 成功。
- 848：第 1 次、约 110 ms 就成功（member epoch 5）。
- 两种都是 A 手上分区为 `[]` 时成功的：broker 只查成员身份和 generation / epoch，不查分区归属。
- 书签 600 → 200，B 闲着不会盖回去；B 被杀后 A 从 200 接手，200–599 要再做一遍。

</details>

**3.** 想在 848 下把 session 设成 12 s、心跳 1 s。在客户端配，和用 `kafka-configs.sh` 按组配，各会怎样？

我的回答（Claude 代答）：客户端配起不来；按组配被拒，因为低于 broker 下限。

<details><summary>参考答案</summary>

- 客户端：`ConfigException: session.timeout.ms cannot be set when group.protocol=CONSUMER`（心跳、分配器同理），消费者起不来。
- 按组：`InvalidConfigurationException`，必须 ≥ `group.consumer.min.session.timeout.ms` 45 s / `min.heartbeat.interval.ms` 5 s。50 s 可以。
- 要更短只能改 broker 的 min 配置。

</details>

**4.** 848 组有 2 个成员、6 个分区，加第 3 个成员。谁会停、停多久？新成员多久拿到分区？和 classic eager range 比呢？

我的回答（Claude 代答）：848 只停被搬的 2 个分区，新成员约 5 s 后拿到；classic 全部交出，但 0.5 s 就分完。

<details><summary>参考答案</summary>

- 848：只有 p2、p5 被收回（入组后约 4.5 s），新成员约 5 s 后拿到。其他 4 个分区一直在处理。等待是心跳节奏（5 s）决定的。
- classic eager range：6 个分区全部交出，0.5 s 内重新分完。
- 平稳、处理快的时候，classic 的「全停」其实很短；848 的好处是「不全停」，代价是「每一步都等心跳」。

</details>

**5.** 实验 8 的风暴条件（每条 400 ms、一批 500 条、interval 30 s）换成 848。会锁吗？poll 超时和重复少了吗？为什么错开起跑时反而比 classic 慢 30 多秒？

我的回答（Claude 代答）：不锁；超时 8 次、重复 7–8 条照旧；慢是因为第一个成员拿了两个分区，要等它下一次 `poll()` 才交出 p0，而那要等 poll 超时。

<details><summary>参考答案</summary>

- 0/9 锁定；poll 超时 8、重复 7–8、提交失败 7–8，跟实验 8 一样。
- 错开起跑 155–162 s（实验 8 124 s）：第一个心跳到的成员拿走 p0、p1，从 p1 取了 200 s 的一批，p0 要等它下一次 `poll()` 才能交出，前 32–38 s 没人处理。
- 同时起跑 134–136 s，只慢约 10 s（每次换手等心跳）。
- 848 去掉锁，去不掉「一批超过 interval」；治本还是调小 `max.poll.records`。

</details>

**6.** 积压时滚动重启：每批 200 条 × 100 ms = 20 s，`max.poll.interval.ms` 60 s。classic cooperative 和 848 下各会怎样？848 为什么会 FENCED？

我的回答（Claude 代答）：classic 等别人那一批做完再 rebalance，停 5–6 s（最多一批 20 s）；848 让出分区要两次 `poll()`，reconcile 超过 60 s 被 FENCED，丢全部分区，组 1–2 分钟才稳定。

<details><summary>参考答案</summary>

- classic busy-def：重启那台的分区停 4.6–6.4 s，一次 21.2 s（正好一批），不重复，没人被踢。
- 848：收到新目标后，要等当前这批做完、`poll()` 一次才开始收回，这次 `poll()` 又拿回一批；再下一次 `poll()` 才调 revoked。进入 RECONCILING 60.0 s（= `max.poll.interval.ms`）还没到位就 FENCED，手上所有分区 lost，重新入组，又生成新目标。
- 3 轮 FENCED 2 / 7 / 1，组稳定要 66–122 s，重复 1–10 条。
- 生产含义：848 下批量监听的批耗时要远小于 interval 的一半。

</details>

**7.** `max.poll.records` 从 500 调到 5，读 60000 条（约 58 MB）。fetch 请求数和 `poll()` 次数各怎么变？

我的回答（Claude 代答）：fetch 请求不变（25 次左右）；`poll()` 从 162 涨到约 12000。

<details><summary>参考答案</summary>

- fetch：24–25 次，每次约 2.3 MB，跟 `max.poll.records` 无关。
- `poll()`：162 / 1240 / 12038 次，就是从缓冲里切得更细。
- 所以调小 `max.poll.records` 治 poll 超时，不增加网络请求。

</details>

**8.** 每秒 10 条 × 1 KB 的 topic，设 `fetch.min.bytes=65536`。延迟和 fetch 次数怎么变？再加 `fetch.max.wait.ms=100` 呢？每秒 5000 条时设 64 KB 呢？

我的回答（Claude 代答）：低流量下每次等满 500 ms，fetch 每秒 2 次，平均延迟约 260 ms；加 100 ms 后 fetch 回到每秒约 10 次，什么都没省，延迟约 60 ms；高流量下请求少 2/3，p99 翻倍。

<details><summary>参考答案</summary>

- 低流量 64 KB：攒不够，等满 500 ms；2 次/s、每次 5 条；平均 262–264 ms，p99 516–519 ms。
- 64 KB + 100 ms：9.6–9.8 次/s，和默认值一样多；平均 58–63 ms（默认约 10 ms）。等待比记录间隔短，攒不起来。
- 高流量 64 KB：61 次/s（默认 180），每次 82 条；p50 4 → 10 ms，p99 8–11 → 20–37 ms；停写后的尾巴等满 500 ms。
- `fetch-latency-avg` 包含这段等待：低流量 108 ms、64 KB 503 ms，不是网络慢。

</details>

## 7. 材料在哪

- 程序：`src/main/java/lab/LabConsumer.java`（`--recommit=blind`、`--metrics-ms`、`--e2e-from`、`poll-error`）、`GroupProbe.java`（848 的 `type= epoch= target=`）。
- 脚本：`experiments/guided/e2-6-commit-fence.sh`、`e2-7-basics.sh`、`e2-1-poll-storm.sh k-*`、`e2-4-rolling-restart.sh *-def | d-848* | s-848`、`e2-8-fetch.sh`；报告 `e2-6-report.py`、`e2-8-report.py`（848 支持加在 `e2-1-report.py`、`e2-4-report.py`）；3 轮预演 `e11-rehearse.sh`（`ROUNDS`、`FETCH_ROUNDS` 选轮次）。
- 3 轮汇总：`notes/data/e11-{fence,basics,storm,roll,fetch}-rehearsal-r{1,2,3}.txt`；成员日志未纳入仓库。
- 结论：`notes/stage-2.md` 的 E2.6–E2.8 节。
