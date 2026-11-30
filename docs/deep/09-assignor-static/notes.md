# 深度实验 9：分配器和静态成员——滚动发布时谁停、停多久（E2.4）

**状态**：11-23 开课，11-24 完成。范围由用户定：E2.4 分配器 + 静态成员；11-24 用户加了 s-range、s-long、s-overrun 三个运行用 3.6.2 再跑。预测、要点、6 道自测题的参考答案都由 Claude 写（用户只看结论），**没有用户自己的错点，掌握程度没检验过，过几天合上答案自己答一遍。** 实验由 Claude 跑，14 个运行 × 3 轮；7 个运行因环境问题重跑过，最终全部有效（r2 d-coop-busy 重启 a 那一段除外，见第 3 节）。11-27 用户读完笔记和追问：一句话按动态、静态成员分开写，要点①②③改成同一个 a/b 例子的分步讲法，「几个词」补 a、b 和动态成员，5 个追问写进文末；自测仍待自己答。

**一句话**：classic 协议下每次 rebalance 都要等所有成员回来报到。**动态成员**（没配 `group.instance.id`）每重启一台都要 rebalance：range（eager，3.2.3 默认；批量消费服务 的分配器也是它，但它是静态成员，平时不走这条）让所有人先交出全部分区，没重启的那台也被打断、被换分区；cooperative 让没搬的分区一直干活，但**被搬的分区回来时要两轮 rebalance，积压时每轮都等别人做完一批，停得比 range 久得多**。**静态成员**在 session 内重启一次都不 rebalance，只停重启那台的分区（停机 3 s 时约 4–9 s），不受批大小影响；停机超过 session、或重启后换了名字，就退回 rebalance，而且更慢。批量消费服务 现在一批提交一次：**一批处理超过 `max.poll.interval.ms` 时，提交位点一次都不前进、同一批反复重做**；静态成员救不了，只让组一直显示 Stable。

对应的生产：批量消费服务（改造后）是 kafka-clients 3.2.3、spring-kafka 2.9.13；2 台 × concurrency 2 = 4 成员，topic **3 分区**（11-28 生产日志核实：机器 1 两个成员拿 p0、p1，机器 2 一个拿 p2、一个空闲；控制台也是 3 分区；之前写的 6 分区是错的）；批量监听 + `AckMode.MANUAL_IMMEDIATE`（一批处理完 ack 一次）；`max.poll.records` 200、`max.poll.interval.ms` 600 s；静态成员 `group.instance.id` = 组名-主机名-IP，spring 给子容器再加 `-n`，`session.timeout.ms` 120 s；分配器没配，3.2.3 默认 `[RangeAssignor, CooperativeStickyAssignor]`，实际用 range。提交失败 `CommitFailedException` 标成不可重试，recoverer 打 WARN「skip DLT and rely on redelivery」后跳过，靠重投。代码注释说「session-timeout 内的重启/失联不触发 rebalance」，这课验证这句话和它的边界。

> 几个词：
>
> - **a、b**：实验里的两个 JVM 进程，各模拟一台应用机器，每个里有 2 个成员（a-1、a-2 / b-1、b-2），对应生产两台机器 × concurrency 2。「重启 a」= 对 a 优雅停、停 3 s、再同样起来（附：追问第二节）。
> - **动态成员**：没配 `group.instance.id`（Kafka 默认）。每次启动由 broker 发一个新的随机 member id；关闭时发 LeaveGroup，broker 立刻 rebalance；回来算新成员，再 rebalance 一次。运行名 `d-` 开头（附：追问第五节）。
> - **分配器**（`partition.assignment.strategy`）：rebalance 时决定哪个分区给哪个成员，由组里一个成员（leader）在客户端算。
> - **eager**（range 等）：每次 rebalance，所有成员先**交出全部分区**（revoked），再等新分配。
> - **cooperative**（cooperative-sticky）：成员留着手上的分区去报到，只交出要搬走的；被交出的分区要等**第二轮** rebalance 才分给新主人。
> - **静态成员**（`group.instance.id`）：成员的固定名字。关闭时不发 LeaveGroup，broker 等满 `session.timeout.ms` 收不到心跳才移出；之前同名回来，直接拿回原分区，**不 rebalance**。运行名 `s-` 开头；批量消费服务改造后是静态成员。
> - **报到栅栏**：classic 协议的 rebalance 要等所有成员在 `poll()` 里重新报到。正在处理一批的成员做完这一批才会去 `poll()`，所以栅栏最长等一批（实验 8）。
> - **fenced**：同一个名字有新成员来了，旧的那个再心跳或提交时收到 `FencedInstanceIdException`（致命，不重试）。
>
> 怎么做（时间 ÷ 10，这次心跳和 session 也缩）：每条 100 ms（生产约 1 s）、`max.poll.records` 200（积压时一批 20 s）、`max.poll.interval.ms` 60 s、`session.timeout.ms` 12 s、心跳 300 ms；2 个 JVM（a、b）× 2 成员 = a-1、a-2、b-1、b-2，6 分区（当时以为照生产，生产实为 3 分区，见第 4 节）。**滚动重启**：SIGTERM 优雅停（做完手上那条、提交、`close()`）→ 停 3 s（≈ 生产 30 s；s-long 停 20 s，超过 session）→ 同样参数重起，等组稳定 15 s，再对 b 做一遍。**平稳**负载 15 条/s；**积压**先每分区写 2000 条，每次都拿满一批。滚动重启的运行每条 `commitSync`；两个 overrun 运行每条 350 ms（一批 70 s > 60 s），照生产一批提交一次、提交失败不重试。kafka-clients 4.2.1（classic 协议），s-range、s-long、s-overrun 另用 3.6.2 跑一遍。起 a、b 时用起跑门，两台先入组再一起开工。

## 1. 五条要点

**① range（动态成员）：重启 a 两次 rebalance，没重启的 b 每次都交出全部分区**

- 分配：按名字排序后切连续的块，6 ÷ 4 余 2，排前面的两个各多 1 个。三轮都是 a-1 p0p1、a-2 p2p3、b-1 p4、b-2 p5，所以重启 a 停 4 个分区，重启 b 只停 2 个。排序规则（3.2.3 源码）：有 `group.instance.id` 按它排，否则按 member id 排，所以静态成员的分配跟名字走，重启前后不变。
- 重启 a 时（附：追问第一节）：
  1. a 停机，a-1、a-2 发 LeaveGroup → 第 1 次 rebalance。b-1 交出 p4、b-2 交出 p5，b 一个分区都没有；重新切成 b-1 p0p1p2、b-2 p3p4p5，**p4 从 b-1 搬到 b-2**。
  2. a 回来，以新成员入组 → 第 2 次 rebalance。b 又交出全部分区，切回初始分配，p4 搬回 b-1。
  3. 接着重启 b，反过来，a 被打断。
- 「打断」= 停消费、提交、交出、等所有人报到，平稳时不到 1 s（偶尔 2–3 s）。「被换分区」= 新主人从最后提交的位点读，没提交的会重复，按分区存的本地缓存或状态作废。

**② 静态成员：session 内重启 0 次 rebalance，代价是重启那台的分区停「停机 + 启动」**

- 重启 a 时（附：追问第四节）：
  1. a 优雅停，`close()` **不发 LeaveGroup**。组里仍是 4 人，a-1、a-2 只是没心跳，开始计 12 s。p0–p3 没人处理，但不 rebalance，b 什么通知都没收到。
  2. a 在 12 s 内用原名字回来报到。broker 认出名字，换成新进程，**直接返回上次的分配**，generation 不变。
  3. a 从最后提交的位点接着处理 p0–p3。
- s-range 三轮 0 次 rebalance，组里一直 4 个成员；a 的分区停 5.4–8.7 s（停机 3 s，加上优雅停、JVM 启动、报到约 2–5 s）；b 不受影响。3.6.2 一样（0 次，停 3.9–8.4 s）。
- 平稳时反而比动态成员停得久：动态时 a 一走，p0–p3 马上交给 b；静态时要等 a 本人回来。
- 积压时（s-range-busy）最稳，只停 3.7–6.1 s：没有 rebalance，就没有栅栏，**不受批大小影响**。

**③ cooperative（动态成员）不打断没搬的分区，但积压时被搬的分区停得最久**

- 重启 a 时（附：追问第三节；假设初始和 range 一样，实际 cooperative 的分配不连续、每轮不同）：
  1. a 离开 → 1 轮：b-1、b-2 **留着** p4、p5 去报到、继续处理，没人要的 p0–p3 分给它们（b-1 p0p1p4、b-2 p2p3p5）。没有分区要从一个成员搬到另一个，一轮完成。
  2. a 回来 → 第 1 轮：目标 2/2/1/1，sticky 尽量少搬，b 每人只还 1 个（比如 p1、p3）。同一个分区不能同时有两个主人，所以这一轮 b 只交出 p1、p3，**a-1、a-2 先分到空列表**。
  3. 第 2 轮：p1、p3 已经没有主人，这才分给 a-1、a-2。a 回来后只有 2 个分区，不再是 p0–p3。
- 平稳：d-coop 7 次 rebalance（a 离开 1 次，回来 2–3 次），比 range 的 4 次多；b 自己的分区三轮都没交出过。停顿和 range 一样不到 1 s 级别，分不出。
- 积压：被搬的分区 cooperative 停 **48–64 s**，range 只停 5–6 s（6 次里 1 次 26.6 s），静态 3.7–6.1 s。没搬的分区两种分配器都不停。
- 原因（r3 时间线）：a2 33.3 s 报到 → 第一轮 rebalance 54.3 s 才完成（等 b 做完手上那批，约 21 s）→ 第二轮 75.4 s 完成（又约 21 s）。积压时每个成员永远在做一批，cooperative 回来时要过两次栅栏。range 回来时只有一轮，b 在栅栏前继续做手上的分区（包括代管的），等的是 a2 闲着，分区不停（推测，按日志时间线是这样，没逐条核）。
- 所以已经用静态成员时，**换 cooperative 收益很小，积压时还更糟**。

**④ 静态成员的三个边界：超时、换名字、撞名**

- **停机超过 session**（s-long，停 20 s > 12 s）：前 12 s 什么都不发生；过期后 rebalance，b 接手 6 个分区；a 回来再 rebalance 一次。共 4 次，a 的分区停 18–20 s（先白等一个 session），b 也停 6–9 s。生产相当于 a 的分区白停 120 s 以上。
- **重启后换名字**（s-newid）：新名字一报到就触发 rebalance，但旧名字的两个成员不会来报到，组卡在 `PreparingRebalance`，组里一度 6 个成员，直到旧名字 session 过期才完成。a 的分区停 16–17 s，b 也停 6–7 s。
- **撞名**（s-clash，a 跑着时又起一个同名 JVM）：新的直接顶替，约 3 s 后旧 a 的两个成员 `fenced`、退出。不 rebalance，分区几乎不停。只踢旧的一方，不是互相踢；有守护进程把旧的拉起来时才会来回顶替。

**⑤ 批量提交 + 一批超 interval：位点一次都不前进，静态成员下组看起来一切正常**

- 一批 70 s，第 60 s 超时，第 70 s 提交这一批时 `CommitFailedException`，跳过不重试；重新报到后从最后提交的位置重投，下一轮还是这 200 条，又超时。**3 分钟里一次都没提交成功，反复做最开头的 800 条**（4 成员 × 200）。
- 动态成员（d-overrun）：4 个成员几乎同时超时、都离组，组变 **Empty**（3 分钟里 1–2 次），2–3 次 rebalance，59–110 s 不在 Stable。
- 静态成员（s-overrun）：WARN `consumer poll timeout has expired` 照打，但**不离组**；本地按 lost 处理，同一 generation 拿回原分区。组一直 Stable、0 次 rebalance、4 个成员，**只看组状态和 rebalance 次数发现不了**，只有 lag 不降、日志反复出现提交失败。3.6.2 一样。
- 和实验 8 对比：每条提交时超时只重复 1 条、进度一直前进；**批量提交把「重复 1 条」变成「整批重做、永远做不完」**。实验 8 设计稿说的「位点不前进」，在批量提交下才成立。

## 2. 我错过的点

预测由 Claude 代写，本课没有用户自己的错点。Claude 的错和漏：

- 预测 5（积压三种）排序错：说 range 最久、cooperative 介于中间。实测 cooperative 被搬分区最久（两轮栅栏），range 只 5–6 s。还说 range「a 回来时所有分区一起停」，按组看 b 一条都没停过。
- 预测 4 低估静态成员的停顿：说 4–5 s，实测 5–9 s，漏算了优雅停和报到。
- 预测 2 说滚动发布 4–6 次 rebalance，实测 4 次（落在下限，a 两个成员离开时合成了 1 次）。
- 预测 9 说动态成员「组一直在 rebalance、分区来回搬」，实际更糟：所有成员一起超时，组整个变 Empty。
- 分析时的错：报告里的「最长处理间隔」不算窗口末尾那段停顿；积压时一个成员会先做完一个分区的一批（约 20 s）再换另一个，单分区本来就有 20 s 空档。我据此一度写成「range 让没重启那台停一整批 21–22 s」，advisor 指出后改成按组算（一组分区一条都没处理的最长时间），这句被推翻。报告脚本已改（97c9f83）。
- 实验环境的坑（都已修）：
  - 脚本 `case` 里 `*-362` 排在 `all-362` 前，3.6.2 那部分整个没跑。
  - `bin/lab` 在源码比 `classpath.txt` 新时每次调用都重编，两个 JVM 同时起会读到写了一半的 class（`ClassFormatError`）。
  - 写入用的 producer 经 shell 函数放到后台，`$!` 是子 shell，清理杀不掉 java，它活满 600 s；10 分钟内复用同名 topic 时，删掉的 topic 立刻被它按 broker 默认的 3 分区重建。
  - macOS 没有 `setsid` 命令，第一次后台预演随会话退出被杀。

## 3. 结果速查

3 轮范围。「重启那台的分区停」：平稳运行看单分区最大端到端延迟（写入到处理完）；积压运行看**那组分区一条都没处理的最长时间**（单分区在积压时有 20 s 轮换空档，不能用）。

| 运行 | 条件 | rebalance | 重启那台的分区停 | 没重启那台 | 重复 | 组 |
|---|---|---|---|---|---|---|
| d-range | 动态，range，平稳 | 4 | 0.5–3.0 s | 被打断：每次交出全部分区，p4 搬走再搬回 | 0 | 2–4 人 |
| d-coop | 动态，cooperative，平稳 | 7 | 0.8–3.4 s | 只交出代管的，自己的不交 | 1–3 | 2–4 人 |
| s-range | 静态，range，平稳 | **0** | 5.4–8.7 s | 不停 | 0 | 一直 4 人 |
| d-range-busy | 动态，range，积压 | 3–4 | 5–6 s（1 次 26.6 s） | 不停 | 0 | 不 Stable 31–71 s |
| d-coop-busy | 动态，cooperative，积压 | 4–6 | **48–64 s**（r1 重启 a 6.6 s） | 不停 | 0 | 不 Stable 33–66 s |
| s-range-busy | 静态，range，积压 | **0** | 3.7–6.1 s | 不停 | 0 | 一直 4 人 |
| s-long | 静态，停 20 s > session 12 s | 4 | 18–20 s | 停 6–9 s | 0 | 2–4 人 |
| s-newid | 静态，重起后换名字 | 1 | 16–17 s | 停 6–7 s | 0 | **最多 6 人** |
| s-clash | 静态，第三个 JVM 用 a 的名字 | 0 | 几乎不停（分区直接给新 JVM） | 不停 | 0–1 | 一直 4 人；旧 a 约 3 s 后 fenced |
| d-overrun | 动态，一批 70 s > 60 s，批量提交 | 2–3 | **位点不动**，反复做前 800 条 | 全部超时离组，组 Empty 1–2 次 | 540–908 | 不 Stable 59–110 s；WARN 12–16，提交失败 6–8 |
| s-overrun | 静态，同上 | **0** | **位点不动** | 组一直 Stable，generation 不变 | 1229–1239 | 一直 4 人；WARN 8，提交失败 8 |
| s-range-362 / s-long-362 / s-overrun-362 | 3.6.2 | 0 / 4 / 0 | 3.9–8.4 s / 19–20 s / 位点不动 | 不停 / 停 5–8 s / 组一直 Stable | 0 / 0 / 1232–1250 | 和 4.2.1 一样 |

- r2 d-coop-busy 重启 a 那一段无效：开跑时 a 先拿了 6 个分区，b 报到后被分到 `[]`，cooperative 的第二轮要等 a 做完一批，直到 a 被停都没轮到 b。这本身也说明：cooperative + 积压时，新成员可能空等一整批以上。
- 没查原因的离群值：d-range-busy r3 重启 b 停 26.6 s；d-coop-busy r1 重启 a 只停 6.6 s。积压的停顿要按「0 到 2 批」的范围看。
- 4.2.1 三轮跑的时候，后台残留着 3–6 个前面运行的写入 producer（上面第 2 节的 bug），各写各的旧 topic，不混数据，只多一些机器负载；积压运行不在 Stable 的时长波动大（31–71 s），可能部分和这个有关。

## 4. 连回生产

- **「session 内重启不 rebalance」证实了**，前提是一台机器重启 < 120 s、名字不变。11-23 用户确认：固定主机，主机名和 IP 不变，一台发布 < 120 s。所以正常发布 0 次 rebalance，另一台不受影响，重启那台的分区停「停机 + 启动」那么久：重启 机器 1 停 p0、p1（约 2/3 的流量），重启 机器 2 停 p2（约 1/3）。**11-28 生产日志证实**：机器 1 在 11-23、11-24、11-25 三次发布，generation 一直是 56（0 次 rebalance），同名回来仍拿 p0、p1，每次停 23–28 s。
- **什么时候会退回 rebalance**：一台重启超过 120 s（a 的分区先白停 120 s，再两次 eager rebalance，另一台也停）；换机器、改 IP（名字变了，整组卡到旧名字过期，约 120 s）；主机名和 IP 都取不到时，代码退回动态成员，每次发布都按要点①走（11-27 读源码，附：追问第五节）。
- **批量 ack 的风险最大**：一批处理超过 600 s（200 条时每条 > 3 s）时，**提交位点一次都不前进、同一批反复重做**。静态成员下组一直 Stable、0 次 rebalance，看组状态的监控和告警都不会响。要看的是：lag 不降、日志反复出现 WARN `consumer poll timeout has expired`、提交失败、`skip DLT and rely on redelivery`。spring 2.9.13 这一层按源码走一遍也是这样：监听方法里 `ack.acknowledge()` 抛 `CommitFailedException` → 整批兜底、不可重试 → recoverer 跳过 → 容器补提交时还没重新报到、又失败被吞 → `poll()` 重新报到按 lost 处理、从最后提交的位置整批重取（spring 本体没跑过）。
- **不建议换 cooperative-sticky**：静态成员已经不 rebalance；万一退回 rebalance，积压时被搬分区停得比 range 久得多。
- **实验 8 第 4 节的推断，这次验证了一半**：静态成员 poll 超时不离组、不 rebalance，所以实验 8 的「击鼓传花」在 批量消费服务 现在的配置下不会出现；但批量提交让进度完全停住，代价更大。
- **生产核对结果（两台 7 天日志）**：
  - **每批约 2 s，离 600 s 约 200 倍**：两台 p99 ≈ 2.03–2.04 s、max 2.9 s，没有一批 > 30 s；时间几乎全在等发送（linger ≈ 2 s，1 个 id 也要 2 s）。7 天里没有 poll 超时、提交失败、lost、Fenced。要点⑤的风险现在离得很远。
  - **分区是 3 个，不是 6 个**：range 按名字排序，机器 1 的两个成员 → p0、p1，机器 2 的第一个成员 → p2，**机器 2 的第二个成员分不到分区、空闲**。三个分区流量差不多（7 天每线程 366–383 万个 id），所以两台负载约 2:1（每天 105 万 : 55 万），原因是 3 个分区分给 4 个成员，不是「6 分区 4:2」。高峰每线程每秒约 8 个 id，上限约 77 条/秒，余量约 10 倍，2:1 现在没影响。
  - `shutdownTimeout` 没配（默认 10 s，配置中心没核），一批 2–3 s，优雅停能做完手上那批。
  - 控制台（11-28 23:26）证实：topic 3 分区、组 STABLE、range、分区归属同上；每分区约 7 条/秒（夜间），堆积 21–51 条 = 正在处理的那一批，没有积压；机器 1 的 memberId 从 11-25 发布到 11-28 没变 → 期间没有 rebalance。生产核对结案。

## 5. 这次没测、别当结论的

- spring-kafka 本体没跑（`storm-replica` 没建），批量 ack 提交失败后的路径只读了 2.9.13 源码；`LabConsumer` 用 `--commit=batch --backoff=none` 仿写。
- 生产的 3.2.3 没跑，最接近的是 3.6.2；「静态成员 poll 超时不离组」在 4.2.1 和 3.6.2 上都看到了，3.2.3 只看了源码。
- 实验按 6 分区做，生产是 3 分区：「重启 a 停 4 个分区、重启 b 停 2 个」这类分区数只适用于实验；生产是 2 个 : 1 个、一个成员空闲。
- 优雅停时批量 ack 的半批怎么处理（`shutdownTimeout`）：本实验每条提交，测不到。
- cooperative + 静态成员的组合没测；KIP-848（`group.protocol=consumer`）没测。
- 积压运行的两个离群值（26.6 s、6.6 s）原因没查；cooperative 积压时「每次换主人都要等新主人做完一批」是按时间线推的，没逐条核。
- 时间 ÷ 10 的换算只看量级：生产每条耗时不知道，「cooperative 积压时停 400–600 s」只是 48–64 s × 10。

## 6. 自测题与参考答案（11-24，Claude 代答，详细答案折叠）

没另说就是：classic 协议，4 成员（a-1、a-2、b-1、b-2）6 分区，range，`max.poll.records` 200，每条 100 ms，`max.poll.interval.ms` 60 s，`session.timeout.ms` 12 s，心跳 300 ms，每条处理完 `commitSync`，平稳负载，停机 3 s。

**1.** range 怎么分这 6 个分区？滚动重启时，重启 a、重启 b 各停几个分区？动态成员时，没重启的那台受不受影响？

我的回答（Claude 代答）：a-1 p0p1、a-2 p2p3、b-1 p4、b-2 p5；重启 a 停 4 个、重启 b 停 2 个；动态成员时另一台每次都交出全部分区、被换分区，平稳时只停不到 1 s。

<details><summary>参考答案</summary>

- range 按名字（静态成员按 `group.instance.id`，动态按 member id）排序后切连续的块，6 ÷ 4 余 2，前两个成员各多 1 个。
- 重启 a 停 p0–p3 四个分区，重启 b 停 p4、p5 两个。
- 动态 range 是 eager：a 离开、回来各一次 rebalance，b 每次都先交出全部分区。a 不在时 3/3 切给 b-1、b-2，p4 从 b-1 搬到 b-2，a 回来再搬回。平稳时停顿不到 1 s（偶尔 2–3 s）。

</details>

**2.** 静态成员，a 停 3 s 后同名重启。几次 rebalance？哪些分区停、停多久？`GroupProbe` 看到组里几个成员？

我的回答（Claude 代答）：0 次；a 的 4 个分区停约 5–9 s，b 不受影响；一直 4 个成员。

<details><summary>参考答案</summary>

- 0 次 rebalance，generation 不变。静态成员关闭时不发 LeaveGroup，broker 要等满 12 s 才把它移出；a 在这之前同名回来，直接拿回 p0–p3。
- a 的分区停「优雅停 + 停机 3 s + JVM 启动 + 报到」，实测 5.4–8.7 s；b 的分区不停。
- 组里一直 4 个成员：a 的两个只是没心跳，还没过期。
- 积压时也只停 3.7–6.1 s：没有 rebalance 就没有栅栏，不受批大小影响。

</details>

**3.** 动态成员、积压负载（每次拿满一批 = 20 s）。range 和 cooperative-sticky 滚动重启，被搬的分区谁停得久？为什么？没被搬的分区呢？

我的回答（Claude 代答）：cooperative 久得多（约 50–60 s 对 5–6 s），因为 a 回来时要两轮 rebalance，每轮都等 b 做完一批；没搬的分区两种都不停。

<details><summary>参考答案</summary>

- cooperative 48–64 s，range 5–6 s（偶尔 26.6 s）。
- cooperative 回来时：第一轮 b 交出要搬走的分区，第二轮才分给 a。两轮都要等 b 的成员在 `poll()` 里报到，而 b 正在做一批 20 s，所以各等约 21 s（r3：报到 33.3 s → 第一轮 54.3 s → 第二轮 75.4 s）。
- range 回来时只有一轮，b 在栅栏前继续做手上的分区（包括 a 不在时代管的 p0–p3），等的是 a2 闲着，分区不停。
- 没搬的分区两种都不停：cooperative 本来就不交出；range 下 b 做完手上那批才去报到，按组看一条都没停。

</details>

**4.** 静态成员三种意外：停机 20 s（> session 12 s）；重启后换了名字；a 跑着时又起一个同名 JVM。各会怎样？

我的回答（Claude 代答）：超时退回两次 rebalance，a 的分区白等一个 session、b 也停；换名字整组卡到旧名字过期；撞名新的顶替旧的、旧的 fenced，不 rebalance。

<details><summary>参考答案</summary>

- 停机超过 session：前 12 s 什么都不发生；过期后 rebalance，b 接手 6 个分区；a 回来再 rebalance。共 4 次（滚动两台），a 的分区停 18–20 s，b 也停 6–9 s（两次 eager rebalance）。
- 换名字：新名字一报到就触发 rebalance，旧名字的成员不会来报到，组卡在 `PreparingRebalance`、一度 6 个成员，直到旧名字 session 过期才完成。a 的分区停 16–17 s，b 停 6–7 s。生产相当于整组停近 120 s。
- 撞名：新的直接顶替，不 rebalance；旧的约 3 s 后心跳或提交收到 `FencedInstanceIdException`、退出。只踢旧的一方。

</details>

**5.** 积压时每条 350 ms，一批 200 条 = 70 s > `max.poll.interval.ms` 60 s。**一批处理完才提交一次**，提交失败不重试、靠重投。动态和静态成员各会怎样？进度往前走吗？监控看什么才发现得了？

我的回答（Claude 代答）：两种都不前进，同一批反复重做。动态成员全部超时离组、组变 Empty；静态成员组一直 Stable、0 次 rebalance，看组状态发现不了，要看 lag 和提交失败。

<details><summary>参考答案</summary>

- 第 60 s 超时，第 70 s 提交这一批失败（`CommitFailedException`），跳过不重试；重新报到后从最后提交的位置重投，还是这 200 条，又是 70 s。3 分钟一次都没提交成功，反复做前 800 条。
- 动态成员：4 个几乎同时超时、都离组，组变 Empty（1–2 次），2–3 次 rebalance，59–110 s 不在 Stable。
- 静态成员：WARN 照打但不离组；本地按 lost 处理，同一 generation 拿回原分区，组一直 Stable、0 次 rebalance。3.6.2 一样。
- 发现手段：lag 不降、提交位点不动；日志 `consumer poll timeout has expired`、`CommitFailedException`（spring 下 `skip DLT and rely on redelivery`）反复出现。只看组状态或 rebalance 次数的告警不会响。
- 对比实验 8：每条提交时只重复 1 条、进度前进；批量提交才让进度完全停住。

</details>

**6.** 批量消费服务 现在：静态成员（session 120 s）、range、2 台 × 2 成员、3 分区（原题写 6，11-28 更正）、批量 ack、200 条 × 600 s、固定主机。正常发布会怎样？什么情况下出事？要不要换 cooperative-sticky？要核对什么？

我的回答（Claude 代答）：正常发布（< 120 s、名字不变）0 次 rebalance，只停重启那台的分区；出事的是一批超过 600 s，整组不前进且看不出来。不换 cooperative。核对每批耗时、两台负载、shutdownTimeout。

<details><summary>参考答案</summary>

- 正常发布：一台重启 < 120 s、主机名和 IP 不变 → 0 次 rebalance，另一台不受影响，重启那台的分区停「停机 + 启动」（机器 1 停 p0、p1，机器 2 停 p2；生产实测 23–28 s）。
- 退回 rebalance 的情况：重启超过 120 s；换机器、改 IP。这时 range 打断所有人，换名字还要整组卡到旧名字过期。
- 最大风险：每条平均 > 3 s 时一批超过 600 s，提交位点一次都不前进、同一批反复重做，静态成员下组一直 Stable，看组状态的告警不会响。
- 不换 cooperative：静态成员已不 rebalance，换了收益小；退回 rebalance 时积压下被搬分区停得更久。
- 核对：每批 total 的最大值；两台负载和 lag 是否平时就 2:1；`shutdownTimeout`（默认 10 s）够不够做完手上那批。11-28 核过：每批约 2 s；3 分区、一个成员空闲、负载约 2:1；10 s 够。

</details>

## 7. 材料在哪

- 程序：`src/main/java/lab/LabConsumer.java`（`--instance-id` 静态成员、SIGTERM 优雅停、`fenced` 日志、`--commit=batch`、每条 `lag=`）、`GroupProbe.java`。
- 脚本：`experiments/guided/e2-4-rolling-restart.sh <运行>|all|all-362|clean`，3 轮预演 `e2-4-rehearse.sh`，报告 `e2-4-report.py`（11-24 加了按组停顿、含窗口末尾）。
- 3 轮报告：`notes/data/e2-4-guided-rehearsal-r{1,2,3}.txt`（旧版报告生成，7 个重跑的运行在段首有标注）；按组停顿重算 `notes/data/e2-4-guided-group-idle.txt`（积压运行以它为准）；结论 `notes/stage-2.md` 的 E2.4 节。原始成员日志没提交，未纳入仓库。
- 重跑：单节点下 `caffeinate -is experiments/guided/e2-4-rehearse.sh`（3 轮约 1.5 小时）；单跑用上表的运行名；完了跑 `clean`。后台长跑要让它脱离会话（macOS 没有 `setsid`，用 `python3 -c 'import os; os.setsid(); os.execvp(...)'`）。

## 附：追问（2026-11-27～28）

没另说就是：动态成员，range，4 成员（a-1、a-2、b-1、b-2）6 分区，平稳负载，a 停机 3 s。

### 「range 让所有人先交出全部分区，没重启的那台也被打断、被换分区」是什么意思

**一句话**：a 重启会触发 rebalance。range 是 eager，没重启的 b 也要先把手上的分区**全部**交出，再领新的，领回来的还可能和原来不一样。

| 时刻 | a-1 | a-2 | b-1 | b-2 |
|---|---|---|---|---|
| 初始 | p0, p1 | p2, p3 | p4 | p5 |
| a 停机，a-1、a-2 发 LeaveGroup → 第 1 次 rebalance：b-1 交出 p4，b-2 交出 p5，再 3/3 切 | — | — | p0, p1, p2 | p3, **p4**, p5 |
| a 回来，新成员入组 → 第 2 次 rebalance：b 又交出全部，再切 | p0, p1 | p2, p3 | **p4** | p5 |

- **打断**：每次 rebalance，b 也要停消费、提交位点、交出全部分区，等所有人报到、分配下发才继续。平稳时不到 1 s，偶尔 2–3 s。
- **被换分区**：p4 在 b-1 和 b-2 之间搬了两次。新主人从最后提交的位点读，原主人处理完没提交的会重复；按分区存的本地缓存或状态作废。
- 生产：「生产默认」指 3.2.3 默认实际用 range。但 批量消费服务 是静态成员，正常发布不 rebalance，这个过程平时不发生；只在退回 rebalance 时出现（重启 > 120 s，或换机器、改 IP）。

### 「a 停机」里的 a 是什么

a 是实验里的一个 JVM 进程，模拟一台应用机器，里面有 2 个 consumer 成员 a-1、a-2；b 同理。对应生产：批量消费服务 2 台机器× spring `concurrency` 2 = 4 个成员，哪台对应 a 没有固定。

「a 停机」= 模拟发布重启 a：发 SIGTERM 优雅停（做完手上那条、提交、`close()`）→ 等 3 s（≈ 生产 30 s）→ 同样参数起来。a 停下时 a-1、a-2 一起离组。组稳定后再对 b 做一遍，就是一次滚动发布。

### cooperative 按同一个例子怎么走

**一句话**：b 自己的分区从头到尾不交出。a 离开时一轮完成；a 回来时 b 只交出要还给 a 的那几个分区，但要等**第二轮**才分给 a。

假设初始和 range 一样（实际 cooperative 分配不连续、每轮不同）：

| 时刻 | a-1 | a-2 | b-1 | b-2 |
|---|---|---|---|---|
| 初始 | p0, p1 | p2, p3 | p4 | p5 |
| a 离开 → 1 轮：b 留着 p4、p5 报到、继续处理，p0–p3 分给 b | — | — | **p4** + p0, p1 | **p5** + p2, p3 |
| a 回来，第 1 轮：目标 2/2/1/1，b 每人只交出 1 个（如 p1、p3），a 先拿空列表 | （空） | （空） | p0, p4 | p2, p5 |
| 第 2 轮：p1、p3 已没有主人，分给 a | p1 | p3 | p0, p4 | p2, p5 |

- 为什么要两轮：同一个分区不能同时有两个主人。第 1 轮 leader 算出 p1 要从 b-1 搬到 a-1，只能先让 b-1 交出，等它确认交出后，第 2 轮再分给 a-1。
- 为什么每轮分配都不同：a 回来后只拿到 2 个分区；接着重启 b 时反过来，又是一次「少搬」的重排。
- 停多久：平稳时两轮都很快，分不出；积压时每一轮都要等 b 做完手上那批（20 s）才报到，两轮各约 21 s（时间线见要点③）。

| | range（eager） | cooperative-sticky |
|---|---|---|
| a 离开时 b 的分区 | 全部交出，p4 被搬走 | p4、p5 不停 |
| a 回来 | 1 轮，b 又交出全部 | 2 轮，b 只交出要还的 |
| 没搬的分区 | 被打断（平稳时 < 1 s） | 不停 |
| 要搬的分区（积压） | 5–6 s | 48–64 s |

### 静态成员按同一个例子怎么走

**一句话**：a 在 session（12 s）内同名回来，**一次 rebalance 都没有**。只有 a 的分区停，b 完全不受影响。

| 时间 | a | broker / 组 | b |
|---|---|---|---|
| 0 s | SIGTERM，做完手上那条、提交、`close()`，**不发 LeaveGroup** | 仍 4 个成员；a-1、a-2 没心跳，开始计 12 s | 照常处理 p4、p5 |
| 0–3 s | 停着 | p0–p3 没人处理，但**不 rebalance** | 照常 |
| 3 s 起 | JVM 启动，a-1、a-2 用**原名字**报到 | 认出名字，换成新进程，**直接返回上次的分配**；generation 不变 | 照常，没收到任何通知 |
| 约 5–9 s | 从最后提交的位点接着处理 p0–p3 | 一直 Stable、4 个成员 | 照常 |

| | range 动态 | cooperative 动态 | 静态成员（range） |
|---|---|---|---|
| 重启 a 的 rebalance 次数 | 2 | 3–4 | **0** |
| b 的分区 | 两次都全部交出，p4 搬走再搬回 | 不停 | **不停，也没收到通知** |
| a 的分区停（平稳） | < 1 s 级别 | < 1 s 级别 | **5.4–8.7 s** |
| a 的分区停（积压） | 5–6 s | 48–64 s | **3.7–6.1 s** |
| a 回来后的分区 | p0–p3 | 不一定（如 p1、p3） | **一定是 p0–p3** |

- 退回 rebalance 的三种情况（停机超过 session、换名字、撞名）见要点④。

### 动态成员是什么意思

**一句话**：没配 `group.instance.id` 的 consumer，也是 Kafka 默认。每次启动入组时 broker 发一个新的随机身份（member id），重启后被当成从没见过的新成员。

| | 动态成员 | 静态成员 |
|---|---|---|
| 怎么配 | 不配 `group.instance.id`（默认） | 配固定的 `group.instance.id` |
| 身份 | broker 发的 member id，形如 `client.id-随机UUID`，每次启动都变 | 固定名字，重启前后不变 |
| 正常关闭 | 发 LeaveGroup，**立刻** rebalance | 不发，等 session 过期 |
| 进程崩溃 | session 过期后 rebalance | 同左 |
| 重启回来 | 新成员入组，**再 rebalance 一次** | 同名回来直接拿回原分区，不 rebalance |
| range 排序依据 | member id | `group.instance.id` |

- 所以动态成员每重启一台至少 2 次 rebalance（离开一次、回来一次）。
- 笔记里运行名 `d-` 开头是动态（d-range、d-coop、d-range-busy、d-coop-busy、d-overrun），`s-` 开头是静态。
- 批量消费服务：改造之前仓库里没有 `group.instance.id`，是动态成员（配置中心里有没有另配没核）；改造后是静态成员，名字 = 组名-主机名-IP（spring 再加 `-n`），可用 `instance-id` 配置项覆盖，**主机名和 IP 都取不到时退回动态成员**（读代码注释）。

### 已经是静态成员了，为什么控制台显示分配器还是 range（11-28）

**一句话**：静态成员和分配器管两件事，可以同时存在。静态成员决定「尽量不 rebalance」，分配器决定「万一 rebalance 了怎么分」。

| | 静态成员（`group.instance.id`） | 分配器（`partition.assignment.strategy`） |
|---|---|---|
| 管什么 | 成员的**身份**：重启后还算不算同一个成员，要不要触发 rebalance | rebalance **真的发生时**，分区怎么切给各成员 |
| 批量消费服务 | 配了：组名-主机名-IP-n | 没配，用 3.2.3 默认 `[RangeAssignor, CooperativeStickyAssignor]`，所有成员都支持时选第一个 → range |
| 在哪看 | 日志 `instanceId=…` | 日志 `protocol='range'`、控制台「分配器 range」 |

- **同名成员在 session 内回来**：broker 直接把上次的分配还给它，**分配器根本不运行**（11-23、11-24、11-25 三次发布都是这样，generation 一直 56）。
- **真的 rebalance 时**（第一次启动、重启超过 120 s、换名字、增减成员）才由 leader 用 range 重新算。静态成员只影响排序：range 按 `group.instance.id` 排，所以结果固定：机器 1-0 → p0、机器 1-1 → p1、机器 2-0 → p2、机器 2-1 空闲。
- 不建议换分配器：静态成员已经让正常发布不 rebalance；万一退回 rebalance，cooperative 在积压时被搬分区停得更久（要点③、第 4 节）。

