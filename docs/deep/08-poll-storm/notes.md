# 深度实验 8：poll 超时和 rebalance 风暴（E2.1 + E2.2 + E2.3）

**状态**：11-20 开课，11-21 完成。范围由用户定：复现 rebalance 风暴（E2.1 poll 超时 + E2.2 坏退避 + pause 对照，顺带 E2.3 心跳停），时间缩到 1/10。预测、要点、6 道自测题的参考答案都由 Claude 写（用户只看结论），**没有用户自己的错点，掌握程度没检验过，过几天合上答案自己答一遍。** 实验由 Claude 跑，14 个运行 × 3 轮全部有效。11-24 用户读完笔记和追问，要点②③按对话里的讲法重写，自测仍待自己答。

**一句话**：一批处理时间超过 `max.poll.interval.ms`，主人就会被踢，手上那条重做一遍，但之前提交的都算数，进度一直往前走。只要被踢的主人有一次没赶上报到，组就锁进「击鼓传花」：分区在两对成员之间来回换，组几乎一直在 rebalance，自己停不下来，直到积压降到一批 < interval。2.8 的 5 秒睡眠式退避每次都让它锁定；换成 pause 或不重试，锁住之后也解不开。唯一可靠的办法是让一批处理时间小于 interval。

对应的生产经历：批量消费服务 修复前（改造前）是 spring-kafka 2.8，逐条监听，`AckMode.MANUAL_IMMEDIATE` 每条处理完立刻 `commitSync`；`DefaultErrorHandler` + `FixedBackOff(5 s, 3 次)`；concurrency 3 × 2 台 = 6 个成员，topic 2 分区；`max.poll.records` 500、`max.poll.interval.ms` 300 s；每条约 4 s，一批 77 条 ≈ 308 s。`CommitFailedException` 和 `RebalanceInProgressException` 都不是 `RetriableException`，提交失败走 5 s × 3 的睡眠退避（2.8.11 源码：`FailedRecordTracker` 里 `Thread.sleep`，不 poll）。

> 几个词：
>
> - **poll 循环**：消费者反复调 `poll()` 取一批、处理完再取。
> - `max.poll.interval.ms`：两次 `poll()` 最多隔多久，超了消费者**自己**的心跳线程主动离组（LeaveGroup）。`session.timeout.ms`：broker 多久收不到心跳就把成员踢掉。
> - **rebalance**：组重新分配分区。classic 协议下所有成员都要重新**报到**（发 JoinGroup），报到窗口（rebalance 超时）= 成员里最大的 `max.poll.interval.ms`。
> - **知道要报到 ≠ 真正报到**：大家靠下一次心跳（默认 3 秒一次）知道要报到，但 JoinGroup 只能由主线程在 `poll()` 里发。**闲成员**（没分到分区）一直在 `poll()` 里，马上报到；**忙成员**（分区主人）要处理完这一批才报到（附：追问第一节）。
> - **generation**：组每完成一次 rebalance 加 1，提交位点要带上它，对不上就被拒。
> - **handler / 退避**：提交失败（被踢后必然发生）之后怎么办。`sleep` 睡着不 poll（2.8）、`pause` 暂停分区继续 poll（2.9）、`none` 不重试（「提交失败不重试」修复）。
> - **锁定 / 击鼓传花**：一代以 4 人完成（被踢的两个没赶上），分区交给闲着的成员，下一轮再反过来。
>
> 怎么做（时间 ÷ 10）：每条 400 ms（生产 4 s），`max.poll.interval.ms` 30 s（生产 300 s），退避 500 ms × 3（生产 5 s × 3）；2 分区、2 个 JVM × 3 线程 = 6 成员、`max.poll.records` 500、每条 `commitSync`，都和生产一样；**心跳 3 s、session 45 s 没有缩**。先写好积压，再起消费者；「同时起跑」用起跑门 `--start-at`：两台先入组、分区先暂停，到点一起开始取数（本机 broker 的 `group.initial.rebalance.delay.ms=0`，不加门总是一台先开工）。「错开起跑」= 先起 m1，它开始处理后再起 m2。程序 `LabConsumer` 仿写 2.8 `DefaultErrorHandler` 的提交失败处理：`sleep`（睡着不 poll）、`pause`（2.9 `ContainerPausingBackOffHandler` 的做法：暂停分区、继续 poll）、`none`（「提交失败不重试」修复 后：不重试）。

## 1. 五条要点

**① poll 超时：被踢的是主人，丢的只有手上那一条**

- 一批处理到 interval（30 s，约 75 条）时，主人的心跳线程打 WARN `consumer poll timeout has expired`、发 LeaveGroup。手上那条处理完，提交抛 `CommitFailedException`，分区算 lost，这条被下一任主人重做。**每次超时重复 1 条**（a-80：2 次超时、2 条重复）。
- 在这之前每条都已提交成功。组在 `PreparingRebalance` 时提交照样成功，所以进度不丢，每轮每分区前进约 73 条，积压做完就停。设计稿里「位点不前进」的说法被推翻了。
- 一个忙着、不 poll 的成员能把整组卡在 `PreparingRebalance` 最长一个 interval：rebalance 要等所有成员报到，它要处理完这一批才会去报到。

**② 击鼓传花：一次没赶上报到，就自己维持下去**

一圈是这样转的（6 成员 2 分区，A、B 是主人，其余 4 个闲着）：

1. A、B 一批超过 interval，各自 poll 超时离组，挑起 rebalance。
2. 闲成员马上报到；A、B 要做完手上那条、再退避，**回来晚了**。
3. 这一代以 4 人完成，分区交给其中两个闲成员（C、D），它们变成新主人、开始忙。
4. A、B 晚到的报到又挑起下一次 rebalance。C、D 正忙、不 poll，组在 `PreparingRebalance` 里卡一整个 interval。
5. C、D 也超时离组。这时 A、B 早已等着，这一代当场完成，C、D 又没赶上。回到第 3 步，角色互换。

- 每一轮被踢的都是上一轮的新主人，而它被踢的原因（一批太长）没变，所以**自己停不下来**。分区在两对成员之间来回换，组 70%–95% 的时间不在 Stable。
- 进入条件：起跑错开（错开起跑 9/9 锁定，第一轮 d-inflow 也是这样锁上的）；主人回来得比其余成员慢，例如睡 5 s 退避（b-sleep5 3/3）。退避只有 0.5 s 时是几十毫秒的赛跑（b-sleep 3 次锁 2 次，d-inflow 3 次锁 2 次，一次只差 60 ms）。

**③ 换 handler 救不了，只有「一批 < interval」可靠**

- handler 只决定被踢的主人「回来报到有多快」，不决定「会不会超时」。根因是一批太长，不改它，换哪种 handler 都是在赛跑碰运气。
- 真锁住以后，sleep、pause、none 一次都没解开过（s-sleep、s-pause 都是 3/3 锁到底）。s-none 有 1 次没锁成：锁住后不到 20 ms，没有退避的主人就赶回来了，那时新主人还没开始干活。
- pause 和 none 只是让主人回来得快些：同时起跑、退避 0.5 s 时 0/3 锁定，pause 5 s 时 1/3。但这里有一处是心跳没缩造成的：实验里一条 0.4 s，远短于 3 s 心跳，主人总能先回来；生产一条约 4 s，比心跳还长。所以「pause 不锁」**不能搬到生产**。
- `max.poll.records=50`（一批 20 s）的 c-fix、s-fix 6/6 都不超时、不锁、没有重复。错开起跑时也只有一次 rebalance：m2 加入时要等 m1 处理完手上这 20 s。

**④ 锁定不拖慢消费：风暴撑多久，要看积压**

- 600 条做完（从开始处理算）：锁定的约 124 s，没锁的约 134 s，不超时的约 123 s（理论 120 s）。没锁的每轮还多等约 3 s，等原主人和闲着的成员重新报到，这又是心跳没缩放的结果。生产 300 s 的 interval 下只差约 1%，可以当一样快。
- 风暴撑多久 = 积压降到「一批 < interval」要多久。d-inflow 流入是处理能力的 80%，每轮净减只有约 13 条/分区，流入的 180 s 里一直超时（3 轮各 17 次、17 条重复）。锁不锁只决定组的样子，第 3 轮没锁也照样每轮超时。
- 风暴的真实代价：每次超时重复 1 条；组几乎一直在 rebalance（看组状态、看 lag 的监控和告警都会乱）；6 个成员只有 2 个在干活。

**⑤ 三种离组：谁动手、多久、日志在哪**

| | 谁动手 | 多久 | 客户端日志 |
|---|---|---|---|
| poll 超时 | 消费者自己的心跳线程，主动 LeaveGroup | 距上次 `poll()` 满 `max.poll.interval.ms`（30 s） | WARN `consumer poll timeout has expired`；之后提交 `CommitFailedException` |
| 心跳停（`kill -STOP`） | broker | 收不到心跳满 `session.timeout.ms`（45 s） | 冻着时什么都没有；解冻后 `UNKNOWN_MEMBER_ID from HEARTBEAT response`、lost、重新入组 |
| rebalance 超时 | broker：入组阶段结束时，把没来报到的忙成员移出 | rebalance 开始后满 rebalance 超时（= interval） | **没有 WARN**；下次提交才看到 `UNKNOWN_MEMBER_ID from OFFSET_COMMIT response` |

- e-stop：STOP 后约 45 s 被踢，再过约 3 s 别人接手 p0（3/3）。解冻后重新入组，range 分配按成员 id 排序，p0 又回到原主人。
- 第三种是跑出来才看到的：锁定时它和 poll 超时几乎同时到点，谁先到算谁的（b-pause5 第 2 轮，8 次 lost 里 2 次没有 WARN）。**只数 WARN 会少数被踢的次数。**

## 2. 我错过的点

预测由 Claude 代写，本课没有用户自己的错点。Claude 的错和漏：

- 预测 3、4 说 sleep、pause、none 三种退避结果差不多，组在 Stable 和 rebalance 之间来回。第一轮碰巧都没锁，看起来对。3 轮后看清：退避影响的是会不会锁定，不影响进度。
- 预测 4 的推论「单靠 5 s × 3 的退避解释不了自持风暴」错一半。5 s 睡眠每次都会锁定，风暴里「击鼓传花、组一直在 rebalance」的样子就是它造成的。但「位点不前进」它确实解释不了。
- 预测 7 把 d-inflow 的击鼓传花归因于流入。实际是起跑错开（第一轮）或几十毫秒的赛跑（续跑），流入只决定风暴撑多久。中途还先归因成「0.5 s 退避 < 3 s 心跳」，被否定了（d-inflow 用的也是 0.5 s）。
- 预测 9 说 pause 5 s 不会锁定，3 次里锁了 1 次。
- 预测 6 只讲了 poll 超时和心跳停，漏了 rebalance 超时被 broker 移出这第三条路。
- 实验设计：
  - 没先查 broker 的 `group.initial.rebalance.delay.ms`（本机是 0），第一轮「同时起跑」靠运气，续跑时连作废 3 次才发现。
  - 心跳没缩放，导致「pause 不锁」和「锁定更快」这两个数字不能直接搬到生产。
  - 报告的 rebalance 次数一开始只数了 Stable 之后的那次（少数），后来改成按 generation 数。

## 3. 结果速查

3 轮各一次（`锁` = 有几代只有 4–5 人；用时从开始处理算到全部提交）：

| 运行 | 条件 | 锁定 | 不在 Stable | poll 超时 / 重复 | 用时 |
|---|---|---|---|---|---|
| a-70 | 每分区约 70 条（一批 28 s） | 0/3 | 2–3 s | 0 / 0 | 29.5 s |
| a-80 | 每分区约 80 条（一批 32 s） | 0/3（1 次有一代 5 人） | 1–7 s | 2 / 2 | 35.6 s |
| b-sleep | 600 条，同时起跑，睡 0.5 s | **2/3** | 锁 90–93 s，没锁 13 s | 8 / 8 | 锁 124–125 s，没锁 134 s |
| b-pause | 同上，pause 0.5 s | 0/3 | 10–13 s | 8 / 8 | 133–134 s |
| b-none | 同上，不重试 | 0/3 | 9–14 s | 8 / 8 | 134 s |
| b-sleep5 | 同时起跑，睡 5 s | **3/3** | 76–79 s | 8 / 8 | 124–125 s |
| b-pause5 | 同时起跑，pause 5 s | 1/3 | 没锁 12 s，锁 68 s | 8 / 8 | 没锁 133–134 s |
| c-fix | 同时起跑，`max.poll.records=50` | 0/3 | 1–3 s | 0 / 0 | 123–124 s |
| s-sleep / s-pause | 错开起跑，睡 / pause 0.5 s | **3/3** | 117–121 s | 7–8 / 8 | 124 s |
| s-none | 错开起跑，不重试 | 2/3 | 锁 119 s | 7–8 / 8 | 124–132 s |
| s-fix | 错开起跑，`max.poll.records=50` | 0/3 | 17–18 s | 0 / 0 | 123 s |
| d-inflow | 同时起跑 + 积压外再写 180 s、每秒 4 条 | 2/3 | 锁 238–242 s，没锁 25 s | 17 / 17 | 锁 278 s，没锁 302 s |
| e-stop | 3 个单成员 JVM，`kill -STOP` p0 主人 70 s | — | 5–6 s | 0 / 0–1 | 约 45 s 被踢 |

- 每轮进度：每分区约 73 条（30 s ÷ 0.4 s ≈ 75，减去最后一条和 rebalance）。
- 第一轮（11-20，旧代码、没有起跑门）的 d-inflow 和 a-80 其实是错开起跑：d-inflow 锁定、282 s 里 269 s 在 `PreparingRebalance`。

## 4. 连回生产

- 事故的条件（2.8 + 每条 `commitSync` + 5 s 睡眠退避 + 一批 77 × 4 s > 300 s + 6 成员 2 分区）对应 b-sleep5：**第一次超时就锁进击鼓传花**，之后只要每批还超过 interval，就一直这样，每轮每分区重复 1 条。
- 「提交失败不重试」修复（提交失败不重试）和 2.9 的 `ContainerPausingBackOffHandler`（批量消费服务 现在也没配）都**治不了**：锁住后解不开，而且每条 4 s 时，「主人先赶回来」的赛跑多半也赢不了（第 1 节③）。
- 真正的修法是让「一批条数 × 每条耗时」小于 interval，留足余量。
- 要核对的：
  - 批量消费服务 现在是 `max.poll.records` 200、`max.poll.interval.ms` 600 s、4 成员 3 分区（原写 6，11-28 生产日志更正，一个成员空闲）。每条 < 3 s 时一批 < 600 s；**如果还是事故时的约 4 s 一条，一批 800 s 照样超时**。事故时的 4 s 是每条 2 次同步发送 × `linger.ms` 2 s（kafka-lab stage-1 E1.1 已证实：同步发送一次 ≈ linger）；批量消费服务 仓库里没有 linger 配置（应在仓库外），现在是多少、平时每条多久，都要核对。11-28 生产日志：现在批量发送，一批约 2 s（max 2.9 s），离 600 s 很远（实验 9 第 4 节）。
  - 4 成员 3 分区下有 1 个闲着的成员（机器 2 的第二个成员）。但现在是静态成员，poll 超时不离组、不 rebalance（实验 9 要点⑤），击鼓传花不会出现；代价换成批量提交下位点不前进。
  - **动态成员时代价比实验大（推断，没测）**：实验里闲着的 4 个本来没分区，所以「锁定不拖慢吞吐」。如果每个成员都有分区，一个成员一批超长，其余成员报到前先交出全部分区（range 是 eager）、干等最长 600 s，**所有分区都会积压**（附：追问第二节）。批量消费服务 现在是静态成员，poll 超时不触发 rebalance，这条不适用（实验 9）。
  - **静态成员可能改变这一切（推断，实验 9 验证）**：批量消费服务 现在配了 `group.instance.id`。3.2.3 源码里静态成员 poll 超时**不发 LeaveGroup**，只本地清 generation，所以「poll 超时 → 马上离组 → 击鼓传花」可能不成立，换成别的样子（见 `09-assignor-static/notes.md`）。
  - 告警别只数 WARN `consumer poll timeout has expired`：rebalance 超时被 broker 移出的没有这一条。
  - 生产 broker 的 `group.initial.rebalance.delay.ms` 默认 3 s，没核对。滚动发布、Pod 重启间隔大于 3 s 时，起跑同样是错开的。

## 5. 这次没测、别当结论的

- 「36 条死循环 3 小时」**仍然没解释**：实验里进度一直往前走，没出现「不前进」。
- 只测了 6 成员 2 分区（事故的形态）。现在 4 成员 3 分区、静态成员，poll 超时不 rebalance，见实验 9。
- 心跳、session 没缩放：pause/none 同时起跑 0/3 锁定、「锁定快约 10 s」这两条只在实验里成立。可以再跑一次心跳缩到 300 ms 的 b-pause、b-none（约 15 分钟），用户没要求，没做。
- spring-kafka 本身没跑（设计稿里的 `storm-replica` 模块没建），用的是 `LabConsumer` 仿写；2.8 的 `commitsDuringRebalance`（提交遇 `RebalanceInProgressException` 存起来、下次 poll 后重提）仿写了，但没观察到触发。
- 只在 kafka-clients 4.2.1 上跑。`prod-fidelity`（3.6.2）没跑，「`PreparingRebalance` 期间提交照样成功」只在 4.2.1 上看到。
- 同时起跑时锁定的比例（2/3、1/3）取决于起跑门对齐的心跳相位，只能说「有时会」，不是概率。
- KIP-848（`group.protocol=consumer`）没测。
- 静态成员（`group.instance.id`，批量消费服务 现在用的）没测，留给实验 9。

## 6. 自测题与参考答案（11-21，Claude 代答，详细答案折叠）

没另说就是：classic 协议，6 成员 2 分区，逐条处理、每条处理完 `commitSync`，`max.poll.records` 500，心跳 3 s、`session.timeout.ms` 45 s。

**1.** 每条 4 s，一批 77 条，`max.poll.interval.ms` 300 s。会发生什么？谁发现、谁离组？之前提交的位点算不算数？重复几条？

我的回答（Claude 代答）：第 300 s 左右主人自己的心跳线程发现超时、主动离组；手上那条提交失败、被别人重做，重复 1 条；之前每条提交都算数。

<details><summary>参考答案</summary>

- 处理到第 75 条左右（300 s）时，主人的心跳线程打 WARN `consumer poll timeout has expired` 并发 LeaveGroup，不是 broker 踢的。
- 手上那条处理完，`commitSync` 抛 `CommitFailedException`（不是 Retriable），分区 lost，不会走 revoke。
- 之前每条都已提交，`PreparingRebalance` 期间提交也成功，下一任从 75 接着做。只有手上那 1 条被重做（a-80：每分区 1 条）。

</details>

**2.** 「击鼓传花」为什么一旦开始就停不下来？什么时候才会停？

我的回答（Claude 代答）：被踢的回来时别人已经到齐，这一代不等它；它的报到又挑起下一次 rebalance，要等新主人超时，那时它早到了、新主人却没赶上。积压降到一批 < interval 才停。

<details><summary>参考答案</summary>

- 锁住后，每次 rebalance 都是被踢的成员回来报到挑起的。新主人正忙不 poll，组在 `PreparingRebalance` 里等它一整个 interval。
- 等新主人超时离组时，其余成员（包括刚才被踢的）早已在 JoinGroup 里等着，这一代当场完成，新主人永远赶不上。
- 停的条件：某次主人能在一批内处理完（积压不足一批 75 条，或 `max.poll.records` 足够小），不再超时。实验里积压做完那一轮就恢复 6 人 Stable。

</details>

**3.** 2.8 的 `FixedBackOff(5 s)` 睡眠式退避，换成 2.9 的 `ContainerPausingBackOffHandler`，或者提交失败不重试（「提交失败不重试」修复），能不能治风暴？

我的回答（Claude 代答）：不能。它们只让主人回来得快一点，锁住后都解不开；要治得让一批 < interval。

<details><summary>参考答案</summary>

- 5 s 睡眠：主人回来比其余成员靠心跳回来慢得多，每次都锁定（b-sleep5 3/3）。
- pause / 不重试：主人回来快，同时起跑时实验里多数不锁。但起跑错开时 sleep、pause 都是 3/3 锁定，none 也锁了 2/3，锁住后没有解开过。生产每条 4 s 比心跳还长，主人先赶回来的赛跑也多半赢不了。
- 治本：`max.poll.records × 每条耗时 < max.poll.interval.ms`，留余量（c-fix、s-fix 6/6 不超时）。

</details>

**4.** 锁定的组比不锁定的慢多少？那风暴的真实代价是什么？

我的回答（Claude 代答）：几乎不慢，进度照走。代价是每次超时重复 1 条、组一直在 rebalance、只有 2 个成员干活，积压不降到一批以下就一直这样。

<details><summary>参考答案</summary>

- 600 条：锁定约 124 s，没锁约 134 s，不超时约 123 s。没锁的反而慢，是因为每轮多等约 3 s 让大家重新报到；生产 interval 300 s 时差约 1%，当成一样快。
- 代价：每次超时重复 1 条；组 70%–95% 的时间不在 Stable，看组状态和 lag 的监控会乱；风暴撑多久取决于积压，流入接近处理能力时会拖很久（d-inflow 每轮净减只有约 13 条）。

</details>

**5.** poll 超时、`kill -STOP`（心跳停）、rebalance 超时：分别是谁让成员离组？多久？客户端日志各看到什么？

我的回答（Claude 代答）：poll 超时是自己的心跳线程 30 s 离组，有 WARN；心跳停是 broker 45 s 踢，解冻后 UNKNOWN_MEMBER_ID；rebalance 超时是 broker 在入组阶段结束时移出没报到的，没有 WARN。

<details><summary>参考答案</summary>

- poll 超时：消费者自己的心跳线程，距上次 `poll()` 满 `max.poll.interval.ms`，WARN `consumer poll timeout has expired`，主动 LeaveGroup。
- 心跳停：broker，满 `session.timeout.ms`（45 s）。冻着的进程什么都打不出来；解冻后心跳回 `UNKNOWN_MEMBER_ID`，分区 lost、重新入组。
- rebalance 超时：broker 在 rebalance 超时（= 成员最大的 interval）到点、入组阶段结束时，把没来报到的成员移出。客户端没有 WARN，下次提交才看到 `UNKNOWN_MEMBER_ID from OFFSET_COMMIT response`。只数 poll 超时的 WARN 会漏掉它。

</details>

**6.** 批量消费服务 现在 `max.poll.records` 200、`max.poll.interval.ms` 600 s、2 台 × concurrency 2 = 4 成员、3 分区（原写 6，11-28 更正）。安全吗？要核对什么？

我的回答（Claude 代答）：每条 < 3 s 才安全；要量平时每条耗时，看有没有 poll 超时、rebalance 和 UNKNOWN_MEMBER_ID。

<details><summary>参考答案</summary>

- 一批最多 200 条，600 s ÷ 200 = 每条 3 s。每条 < 3 s（留余量最好 < 2 s）才不会超时。事故时每条约 4 s，那样一批 800 s，照样超时。
- 核对：平时和高峰时每条监听耗时；日志里有没有 `consumer poll timeout has expired`、`UNKNOWN_MEMBER_ID from OFFSET_COMMIT`；组有没有频繁 rebalance。
- 4 成员 3 分区、静态成员：poll 超时不离组，不会击鼓传花；但批量提交下一批超时会让位点不前进（实验 9）。11-28 生产实测一批约 2 s，离 600 s 很远。

</details>

## 7. 材料在哪

- 程序：`src/main/java/lab/LabConsumer.java`（`--backoff=sleep|pause|none`、`--start-at` 起跑门）、`GroupProbe.java`（每秒看组状态、主人、提交位点）。
- 脚本：`experiments/guided/e2-1-poll-storm.sh`（14 个运行，`all` / `clean`），报告 `experiments/guided/e2-1-report.py`。
- 3 轮预演的报告：`notes/data/e2-1-guided-rehearsal-r{1,2,3}.txt`；结论 `notes/stage-2.md` 的 E2.1–E2.3 节。原始成员日志没提交，11-21 删 worktree 时一起删了，要看逐条时间线得重跑。
- 重跑：单节点下 `caffeinate -is experiments/guided/e2-1-poll-storm.sh all`（约 34 分钟），完了跑 `clean`；单跑可以用上表的运行名。

## 附：追问（2026-11-23）

### 报到时，忙着的成员和闲着的成员分别怎么报到

**一句话**：「知道要报到」和「真正报到」是两件事。知道靠心跳线程，闲的忙的一样，rebalance 开始后 3 s 内都会知道。真正报到（发 JoinGroup）只能由主线程在 `poll()` 里做。闲的成员一直待在 `poll()` 里，马上就报到；忙的成员要把这一批处理完、回到 `poll()` 才报到。

**broker 这边**：rebalance 开始（记作 T0）时，broker 不主动通知任何人，只在之后的心跳回复里回 `REBALANCE_IN_PROGRESS`。人到齐了这一代马上完成；到 T0 + rebalance 超时（成员里最大的 interval，实验里 30 s）还没到的，被移出组。

**共同的第一步（源码 4.2.1）**：心跳线程收到 `REBALANCE_IN_PROGRESS` 后只在本地立一面旗（`rejoinNeeded = true`），并打 INFO `Request joining group due to: group is already rebalancing`，**它自己不发 JoinGroup**（`AbstractCoordinator` 1259–1265、1107–1112 行）。主线程下次进 `poll()` 时看到这面旗，才打 INFO `(Re-)joining group` 并发 JoinGroup（`ConsumerCoordinator.poll` → `ensureActiveGroup`）。

| | 闲着的成员（没分到分区） | 忙着的成员（分区主人） |
|---|---|---|
| 主线程在干什么 | 一直在 `poll()` 里转圈，取不到数据 | 在业务代码里逐条处理，不调 `poll()`（sleep 退避也算忙） |
| 什么时候知道要报到 | 下一次心跳，T0 后 0–3 s，取决于心跳相位 | 一样 |
| 什么时候真正报到 | 立旗后主线程转下一圈就发，几乎同时 | 这一批处理完、回到 `poll()` 才发 |
| 等报到结果时 | 在 `poll()` 里等，broker 扣着回复不给，直到人齐或超时；心跳线程这时停掉 | 照常处理、照常提交，实验里位点一直前进；心跳线程照常心跳，session 不会超时（源码注释：rebalance 期间继续心跳，保证在 rebalance 超时内不被踢） |
| 两行 INFO 之间隔多久 | 约 0 | 这一批剩下的处理时间 |

**忙着的成员有三种结局，看哪个先到**：

- **a. 先处理完这一批**：回到 `poll()`，交出分区（range 是 eager，报到前全部交出），发 JoinGroup，赶上了。它多半是最后一个到的，它一到这一代就完成。在这之前整组卡在 PreparingRebalance，就是要点①说的「一个忙成员能把整组卡住最长一个 interval」。
- **b. 自己的 poll 超时先到**（距上次 `poll()` 满 interval）：心跳线程打 WARN `consumer poll timeout has expired` 并发 LeaveGroup，broker 把它移出。这时其余人早已报到，这一代当场完成，不带它。手上那条做完后提交，抛 `CommitFailedException`。之后它回到 `poll()`，以新成员身份报到，又挑起下一次 rebalance，这就是击鼓传花的下一轮。
- **c. broker 的 rebalance 超时先到**：入组阶段结束时，broker 把它移出。客户端没有 WARN，下次提交才看到 `UNKNOWN_MEMBER_ID from OFFSET_COMMIT response`。

**b 和 c 哪个先到（推断：源码加时间先后，原始日志已删，没逐条核对）**：两个时钟都是 interval 长（30 s），b 从它上次 `poll()` 算，c 从 T0 算。

- 通常它上次 `poll()` 早于 T0，所以 b 先到。
- c 只在一种情况下先到：T0 之后、心跳还没把消息带到之前（≤ 3 s 的空当），它恰好 `poll()` 了一次。这次拿到了新一批，却没报到，poll 计时也被重置到 T0 之后。
- 刚接手分区的新主人最容易碰上：它一拿到分区就 `poll()` 取数，被踢的人恰好在这时回来报到。这可以解释 c 为什么少见（b-pause5 r2 的 8 次 lost 里只有 2 次）。

**要亲眼看**：重跑时 grep 这两行 INFO。闲成员的 `Request joining group due to` 和 `(Re-)joining group` 几乎同一时刻；忙成员两行之间隔着这一批剩下的处理时间，隔超过 interval 就是 b 或 c。

### 整组都要等这个忙成员吗？最多等多久

**一句话**：要等。这一代要等所有成员都报到才能完成，最多等一个报到窗口：从 rebalance 开始（T0）算，满成员里最大的 `max.poll.interval.ms`。实验里是 30 s，事故时是 300 s，批量消费服务 现在是 600 s。

**实际等多久**：等到下面三件事里最早的一件。

- 忙成员处理完这一批、回到 `poll()` 报到（结局 a）：等的就是这一批剩下的处理时间。
- 忙成员自己 poll 超时离组（结局 b）：最晚到它上次 `poll()` + interval。它上次 `poll()` 通常早于 T0，所以这一条一般比窗口先到。
- 报到窗口关闭（结局 c）：T0 + interval。

所以最坏情况接近一个完整的 interval：一批的处理时间 ≥ interval，而 T0 恰好落在它刚取完这一批之后。有几个忙成员时，等最慢的那个，上限还是这个窗口。实验佐证：锁定时组 70%–95% 的时间不在 Stable（要点②）。

**「卡住」时别的成员在干什么（源码 4.2.1 `ConsumerCoordinator.onJoinPrepare`）**：

- **eager（range，实验和 批量消费服务 都是）**：每个成员报到前先**交出自己全部分区**。报到完就只在 `poll()` 里等回复，一条也不消费。整组只剩忙成员还在处理它手上那一批，其余分区全停。
- **cooperative**：报到时不交出分区，等回复期间 `poll()` 照常取数、照常消费（`poll()` 里入组不阻塞）。要等的只是需要挪动的分区。这是源码推断，实验 9 的 d-coop 会实测。

**连回生产（推断，没测）**：实验是 6 成员 2 分区，闲着的 4 个本来就没分区，停了也不损失吞吐，所以「锁定不拖慢吞吐」。如果每个成员都有分区（动态成员），一个成员一批超长时，其余成员报到后交出分区、干等，最长 600 s，**所有分区都会积压**，不只是慢的那个成员的分区。11-28 更正：批量消费服务 实为 4 成员 3 分区、静态成员，poll 超时不 rebalance（实验 9），这条推断不适用于现在的 批量消费服务。
