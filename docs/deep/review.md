# 深度实验复习卡（实验 0–11）

**状态**：12 个实验全部完成（实验 7–11 的预测、讲评、自测都由 Claude 代答）。待做 / 重测：实验 11 自测 8 题（第 48–55 题）、实验 10 自测 6 题（第 42–47 题）、实验 9 自测 6 题（第 36–41 题）、实验 8 自测 6 题（第 30–35 题）、实验 7 自测 6 题（第 24–29 题），都是 Claude 代答过，自己合上答案答一遍；实验 3 自测第 2、3 题；实验 4 自测第 2、3、4 题；实验 5 自测第 1 题后半、第 2、3 题；实验 6 自测第 3、4、5、6 题。

**一句话**：`batch.size` 不只是「攒批大小」。它同时决定货位数、箱子能长多大、分区换得多快。设成 64 MB，三样全坏，而平时每箱只装几百 KB，大上限换不来任何好处。另外三件事要一直记着：**错误大多只在回调里**；**配置没生效时几乎没有痕迹**；**重发会造成重复和乱序，回调全是成功，只有幂等挡得住**；**一个慢而没挂的副本能把 `acks=all` 拖到成片过期，副本不足告警却不响**；**消费者一批处理超过 `max.poll.interval.ms` 就会被踢，一次没赶上报到就锁进「击鼓传花」，换退避方式救不了，只有一批 < interval 可靠**；**批量提交时一批超 interval，提交位点一次都不前进，静态成员下组却一直显示 Stable**；**只按节拍提交位点时，工具 LAG 是一条「速率 × 间隔」的锯齿，加分区、加成员都不改，判断真积压要看波谷**；**提交被拒后别「抓住再提一次」，broker 不查分区归属，书签会倒退**；**新协议 848 没有全组停顿，但每次换手要等心跳和原主人的下一次 `poll()`，积压 + 长批时会被 FENCED，比 classic 更糟**；**`max.poll.records` 不多发请求，`fetch.min.bytes` 只对大流量省请求**。

结构和各实验的 `notes.md` 一样。这里只放跨实验的东西，单个实验的细节点表里的链接去看。

## 1. 要点

**① 一页总览**

| 实验 | 问的是什么 | 一句话结论 | 关键数字 |
|---|---|---|---|
| [0. 书签](00-bookmark-reset/notes.md) | 为什么改 `earliest` 补不回数据 | **有书签时 `auto.offset.reset` 不起作用**；一条没读也会有书签；补数只能停组后 `--reset-offsets` | 同样配 `earliest`：老组读 0 条，新组读 5 条 |
| [1. BufferPool](01-bufferpool/notes.md) | 64 MB 时 broker 一慢，为什么业务线程卡住 | **货位 = `buffer.memory` ÷ `batch.size`**，没装满也占一整格；要开新箱子却没货位时，`send()` 在调用线程上等 | 64 MB 只有 2 个货位，卡 3.1 秒和 6.4 秒；256 KB 有 512 个，不卡 |
| [2. 箱子超限](02-batch-too-large/notes.md) | `batch.size` 大于 broker 上限会怎样 | **平时 linger 限制箱子大小，停顿后补发时只有 `batch.size` 能限制**；拆箱不一定救得回来 | 停顿 200 ms 就造出 1.4 MB 的箱子；3.6.2 被拒 2048 次；丢一整箱约 3.6 万条 |
| [3. 粘性分区](03-sticky-partitioner/notes.md) | 不带 key 时在一个分区上停多久 | **按字节计数器换分区，箱子发走不清零**；1 倍还是 2 倍看 sender 有没有空 | 64 MB 时每段约 10 秒，60 秒只碰到 10 个分区中的 3 个 |
| [4. 大消息](04-large-records/notes.md) | 一条消息比箱子大、比上限大会怎样 | **比 `batch.size` 大只是单独一箱**；**下一条放不下，箱子才算满**；超限的错误走回调，`send()` 不抛 | 95 KB 单独一箱：20 条/秒等 55 ms，2 条/秒等 485 ms |
| [5. 压缩](05-compression/notes.md) | 压缩怎么压，CPU 花在哪 | **整箱压，压缩比有天花板**；开了压缩 `batch.size` 比的是**估算的压缩后大小**；CPU 主要在 `send()` 调用线程 | 每箱 1 / 11 / 201 条 → 2.8 / 5.5 / 6.3 倍；16 KB 的箱子开头 8 条、后来 35~46 锯齿；zstd 级别 9 比 3 压缩比只高 14%，压缩 CPU 约 3.5 倍 |
| [6. 幂等](06-idempotence/notes.md) | 重发会不会重复、乱序，幂等挡得住什么 | **broker 拿「寄件人编号 + 流水号」对号**，下一号写、收过的不写、跳号拒；关幂等时回执超时 → **重复**、被退回整箱倒序重发 → **乱序**，回调全是成功；**没明说就会被冲突配置悄悄关掉** | 关幂等：重复 30（单节点）、重复 408 + 乱序 259（3 节点）；在途 1：乱序 0、重复 58；开幂等：全是 0；过期失败 315 > 缺 286 |
| [7. acks 与慢副本](07-acks/notes.md) | `acks` 平时多付多少；一个副本变慢拖慢了谁 | 平时 `acks=all` 只多约 1 ms；**`acks=all` 等 ISR 里最慢的那个**，慢副本因为 leader 跑不到它前面而一直算「追平」，**不被移出、不告警**；有慢副本时**每秒确认 ≈ 每请求条数 ÷ 一轮复制**，在途数没用、`batch.size` 才是杠杆；`acks=1` 生产者不受影响，但移出前 HW 卡住拖消费者 | p50 3.3 / 4.6 / 6.1 ms；慢 300 ms：每秒 139 条，40001 条只确认 17266，第 125–130 秒才见第一个失败；慢 30 ms：p50 5.8 s，256 KB 降到 180 ms；`acks=1` 第 42 秒移出 |
| [8. poll 超时与风暴](08-poll-storm/notes.md) | 一批处理超过 `max.poll.interval.ms` 会怎样；2.8 的睡眠式退避为什么像风暴 | 主人被自己的心跳线程踢出，**只重做手上那 1 条，进度一直前进**；被踢的一次没赶上报到就锁进**击鼓传花**（分区在两对成员间来回换、组几乎一直 rebalance），睡 5 s 必锁，**锁住后 pause / 不重试都解不开**；只有一批 < interval 可靠；锁定不拖慢吞吐，撑多久看积压 | 时间 ÷ 10：每轮每分区约 73 条、每次超时重复 1 条；错开起跑 9 次锁 8 次，睡 5 s 3/3；`max.poll.records=50` 6/6 不超时；600 条锁定 124 s、没锁 134 s、不超时 123 s；STOP 后约 45 s 被 broker 踢 |
| [9. 分配器与静态成员](09-assignor-static/notes.md) | 滚动发布时谁停、停多久；静态成员、cooperative 有什么用、边界在哪 | range 按名字切块（重启 a 停 4 个分区），eager 每次打断所有人；**静态成员 session 内重启 0 次 rebalance**，只停重启那台的分区；超过 session、换名字会退回 rebalance、更慢；cooperative 不打断没搬的分区，但**积压时被搬分区停得最久**（两轮栅栏）；**批量提交 + 一批超 interval → 位点不前进，静态成员下组一直 Stable** | 时间 ÷ 10：静态 0 次、停 5–9 s；range 4 次、cooperative 7 次；积压被搬分区 cooperative 48–64 s、range 5–6 s、静态 3.7–6.1 s；超过 session 18–20 s、换名字 16–17 s；overrun 3 分钟 0 次提交成功 |
| [10. 位点锯齿](10-commit-sawtooth/notes.md) | 积压告警为什么没积压也天天报；扩分区、扩成员有没有用；崩溃重放多少 | **工具 LAG = 日志末尾 − 已提交位点**，按节拍提交时是锯齿，**波峰 = 总速率 × 提交间隔**，真实滞后接近 0；分区、成员（统一节拍）都不改幅度；重放 = 速率 × 距上次提交；**重启后工具 LAG 冲到约 2 倍波峰**（新进程等下一个节拍才提交），真实滞后几秒就追平；看波谷不看波峰 | 时间 ÷ 10：1000 条/s × 18 s → 波峰 1.75–1.80 万（12 分区、4 成员一样）；自动 5 s → 4.5k–4.97k；每批提交无锯齿；节拍前 kill -9 重放约 1.7 万、7 s 拿回分区、7–8 s 追平、LAG 冲到 3.6 万 |
| [11. 提交被拒、848、fetch](11-commit-848-fetch/notes.md) | 被拒的提交能不能再提；新协议 KIP-848 下风暴和滚动发布怎样；fetch 参数省什么 | 迟到提交两种协议都拒，但**重新入组后盲目重提两种都收**（只查 epoch，不查分区归属），书签倒退；848 的 session / 心跳由 broker 定（≥ 45 s / 5 s），**换手等心跳和原主人的下一次 `poll()`**：风暴不锁但不更快，积压 + 长批时 reconcile 超 `max.poll.interval.ms` 被 **FENCED**；`max.poll.records` 不改 fetch 次数，`fetch.min.bytes` 大流量少 2/3 请求、延迟翻倍 | 重提：classic 5 次 / 510 ms、848 1 次 / 110 ms，书签 600 → 200；风暴 155–162 s（实验 8 124 s）；d-848-busy FENCED 1–7 次、组 66–122 s 才稳（classic 3–6 s）；fetch 25 次对 `poll()` 162 / 12038 次；5000 条/s 下 180 → 61 次/s，p99 8–11 → 20–37 ms |

**② 主线：`batch.size` = 64 MB 的四个后果**

```
batch.size = 64 MB
 ├─ 货位只有 128 ÷ 64 = 2 个                → broker 一慢，send() 卡业务线程（实验 1）
 ├─ 箱子最大能长到 64 MB > broker 上限 1 MB → 一次停顿就可能被拒、丢一整箱（实验 2）
 ├─ 每个分区要写满 64 MB 才换               → 每段约 10 秒，少数分区忙、其余闲（实验 3）
 └─ 卡住的分区也要写满 64 MB 才换走         → 丢失量约一个 64 MB 箱子（实验 2 × 实验 3）
```

改成 256 KB 后：512 个货位，箱子到不了 1 MB，约 40 ms 换一次分区。代价只有一个：broker 长时间慢时，内存约 20 秒用完（不压缩时），之后一样会卡，所以还要靠回调计数和告警。

**③ 谁在限制箱子大小**

| 情况 | 箱子多大 | 出处 |
|---|---|---|
| 平时匀速、sender 有空 | min(linger × 速率, `batch.size`) | 实验 1、3 |
| 停顿后一口气补发 | linger 还没到，**只有 `batch.size` 拦得住** | 实验 2 |
| broker 慢、sender 取不走 | linger 到了也走不了，一直装到 `batch.size`（实测 64.0 MB） | 实验 1 |
| 单条比 `batch.size` 大 | 箱子按这一条的大小开，`batch.size` 拦不住；只有 `max.request.size` 和 topic 上限管得住 | 实验 4 |
| 开了压缩 | `batch.size` 比的是估算的压缩后大小，偏保守，磁盘上的箱子小一截 | 实验 5 |

- linger 是**时间**，不是切箱子的刀：一口气放进来的消息，它切不开。
- **下一条放不下，箱子才算满**。所以每条等多久 ≈ min(下一条的间隔, `linger.ms`)（实验 4）。

**④ 错误从哪里出来**

| 情况 | `send()` 抛吗 | 默认日志 | 怎么发现 |
|---|---|---|---|
| 等内存超时 `BufferExhaustedException`（实验 1） | 不抛，走回调 | 没有 WARN | 回调；指标 `buffer-exhausted-total` |
| 单条超过 `max.request.size`（实验 4） | 不抛，走回调 | 没有 | 回调；指标 `record-error-total` |
| broker 拒收只有一条的箱子（实验 4） | 不抛，走回调 | 没有 WARN，不重试 | 回调 |
| 箱子超过 broker 上限（实验 2） | 不抛，走回调 | 大量 WARN：`MESSAGE_TOO_LARGE`、`splitting and retrying` | 日志能看到在重试，丢了多少只有回调知道 |
| 线程池满了丢任务（实验 1） | 根本没调 `send()` | 只有拒绝策略那行日志 | Kafka 的回调和指标都看不到 |
| 3.6.2 写了 `compression.zstd.level`（实验 5） | 不报错，不生效 | 一条 INFO | 搜 `supplied but are not used` |
| 回执超时、被退回，生产者自己重发（实验 6） | 不抛，回调**成功** | WARN `Got error produce response … retrying … Error: XXX` | 日志只说明重发过；有没有重复看幂等开没开，只能读回磁盘对编号 |
| 消息过期（实验 6） | 不抛，走回调 `TimeoutException: Expiring …` | 没有额外 WARN | 回调；失败的里面有一部分其实写进去了（失败 ≥ 缺） |
| 慢副本拖住 `acks=all`（实验 7） | 不抛；回调先全是成功、越来越慢，约 2 分钟后成片 `TimeoutException` | 没有额外 WARN；ISR 不变，副本不足告警不响 | 生产者 `record-queue-time-avg`、`buffer-available-bytes` 前几秒就异常；`request-latency-avg` 卡在「在途 × 一轮复制」不再涨，会低估 |
| 消费者一批超过 `max.poll.interval.ms`（实验 8） | — | WARN `consumer poll timeout has expired`；之后提交 `CommitFailedException`、分区 lost | 日志；但 rebalance 超时被 broker 移出的**没有这条 WARN**，只在下次提交见 `UNKNOWN_MEMBER_ID from OFFSET_COMMIT`，只数 WARN 会少数 |
| 静态成员一批超过 interval、批量提交（实验 9） | — | WARN `consumer poll timeout has expired`、提交 `CommitFailedException`（spring：`skip DLT and rely on redelivery`），但组一直 Stable、0 次 rebalance | lag 不降、提交位点不动；**只看组状态和 rebalance 次数的告警不响** |
| 提交被拒后「抓住再提一次」（实验 11） | 不抛，重提**成功** | 只有前面那条 `CommitFailedException`；classic 重提前还有几次 `RebalanceInProgressException` | 只有已提交位点倒退（探针 / `kafka-consumer-groups.sh`）；接手的人不再提交时一直停在旧位置 |
| 848 下积压 + 长批，让出分区超过 `max.poll.interval.ms`（实验 11） | — | INFO `transitioned from RECONCILING to FENCED`，之后 `lost`；没有 poll 超时 WARN | 组长时间 Reconciling、group epoch 一直涨；重复处理；按 INFO 日志数 FENCED |
| 幂等被冲突配置悄悄关掉（实验 6） | 不报错 | INFO `Idempotence will be disabled …`（3.6.2 在途 > 5 是 WARN） | `ProducerConfig values` 里 `enable.idempotence = false`，也是 INFO |

- 所以：`send()` 必须挂回调并计数告警。只写 `try { send() } catch` 等于没接。
- `max.block.ms` 是等待**上限**，货位一腾出来就结束。
- broker 慢时消息总要排队，配置只决定谁来承担：业务线程（64 MB 长等待）、内存（256 KB）、还是消息直接失败（64 MB 短等待）。

## 2. 我错过的点

每个实验具体错在哪，看各自 `notes.md` 的第 2 节。这里是反复出现的几类（实验 7–10 的预测和自测由 Claude 代写，没有用户错点，不计入）：

| 通病 | 例子 | 怎么防 |
|---|---|---|
| **缺事实，不缺规则** | 实验 0：知道「有书签就不看配置」，但以为一条没读就没有书签 | 先确认当前状态，再套规则 |
| **把上限当成实际值** | 实验 1：`max.block.ms` ÷ 货位数；实验 2：以为被拒的箱子是 64 MB | 问一句：这是「最多」还是「实际」 |
| **箱子什么时候发走没想清** | 实验 2：以为 linger 把补发切成 4 箱；实验 4：让第 2 条一放进去箱子就走（预测和自测错了两次） | 画时间线，标出哪一刻箱子算满 |
| **间隔和等待混了** | 实验 4：两次把「多久进来一条」当成「一条等多久」 | 写下一个时间，先问它是哪一种 |
| **只看一边** | 实验 5：压缩比只看分子；实验 3：把 B 装不满当原因（其实是结果） | 比率看分子分母各怎么变；分清因果 |
| **自己写过的事实没用上** | 实验 2 预测 4 的答案在预测 1 里；实验 5 预测 8 和预测 5 矛盾；实验 4 预测 5 没用上实验 1 的回调机制 | 答之前扫一眼前面写过的 |
| **理由不能区分选项** | 实验 5 预测 4：「压缩在生产者做」在三个选项下都成立 | 问：换一个选项，这句话还成立吗 |
| **把两个数混成一个** | 实验 5 自测：把固定余量 1.05 当成会变的估计值；实验 6：offset 和发送编号；broker 回错误码当成回调失败 | 公式里每个数各写一句「它变不变」；错误先问「谁收到的、谁处理」 |
| **前后自相矛盾** | 实验 6 预测 2：producerId 先说一样后说不同；预测 11：说会乱序，又说 broker 拒收第 2 箱 | 写完回头读一遍，看几问能不能同时成立 |
| **只答结论、不写理由** | 实验 6 预测 10、11；自测 3 漏了「幂等被悄悄关」这一环 | 每问写「会/不会，因为……」 |
| **算术和单位** | 实验 3：除数抄错、65536 ÷ 323 算成 20、KB 写成字节；实验 4：往上取整成 3 条 | 反向验算；箱子里只能放整条，往下取整 |
| **看错了输出** | 实验 2：`sent` 填成 `acked`，`failed` 看了进度行；实验 4：「走回调」后没问有没有回调 | 最终值看 `summary`；错误交给了谁、有没有人接 |

**通用方法**（做预测和排查时用）：

1. **预测时写出前提**。实验 3 的主预测错了，但写了前提，跑完就知道是哪一条没成立。
2. **数量级题算完反向验算**：总量 ÷ 速率。64 MB ÷ 6.3 MB/s ≈ 10 秒，一眼看出 1.05 秒不对。
3. **「进 − 出」推内存和积压**：余量 ÷ 净减少速度 = 能撑多久。
4. **一次的数字不能当结论**：实验 2 同配置重复跑，失败数在 0 和约 3.6 万之间跳；线程 CPU 单次能差几百毫秒。
5. **源码推断要实测**：实验 9 推翻了 Claude 预测的「积压时 range 最久」（实际 cooperative 被搬分区最久）；实验 8 推翻了设计稿的两条（风暴时「位点不前进」；「pause 就不风暴」）；实验 3 按源码推出 2 倍，实测 1 倍；实验 4、5 各推翻了设计稿的一条（超限从 `send()` 抛出；压缩 CPU 只看发送线程）。
6. **平均值不是单个**：`batch-size-avg` 不是某个箱子的大小；段长看中位数。
7. **指标先在没有干扰时校准**：实验 9 积压时单分区本来就有 20 s 轮换空档，用单分区间隔会把正常空档当成停顿；先看不重启时这个指标是多少，再看重启时。
8. **先问指标量的是什么**：实验 10 的 LAG 量的是「距上次提交」，不是「还差多少没读」；采样间隔也会让波峰看起来偏低（500 ms 少看约 500 条），别把采样偏差当现象。
9. **「带了编号」不等于「查了归属」**：实验 11 以为 848 的提交带 member epoch 就会查分区归不归你，实际只查 epoch，盲目重提照样成功；设计稿上的「配置被忽略」「打弃用日志」也被实测推翻，新版本的行为先跑一遍再写。

## 3. 结果速查

只列最常用的数，完整的表在各实验 `notes.md` 的第 3 节。

| 实验 | 条件 | 结果 |
|---|---|---|
| 0 | 1 个分区已有 5 条；组配 `latest` 首次启动，一条没读 | 约 5 秒后书签 = 5；改 `earliest` 读 0 条；全新的组读 5 条 |
| 1 | 6.3 MB/s，`buffer.memory` 128 MB，broker 慢约 20 秒 | 64 MB：`send()` 最长卡 6356 ms；256 KB：不卡，内存最低剩 15.8 MB；64 MB + 等 100 ms：失败 113 条。三者 ack p99 都约 20 秒 |
| 2 | 6.3 MB/s，broker 正常，上限约 1 MB，发 30 秒 | 256 KB：0 失败；64 MB + 4.2.1 幂等开：失败 36441 条；64 MB + 3.6.2：被拒 2048 次，失败 764 条（预演多数约 3.7 万条） |
| 3 | 6.3 MB/s，10 个分区，`linger.ms` 50 | 256 KB：每段 140 条，约 1 倍；不限速：276 条，2 倍；64 MB：每段 35556 条、约 10.5 秒，只碰到 3 个分区 |
| 4 | `linger.ms` 1000；每条 95 KB 或 2 MB | 256 KB 箱子每箱 2 条，等 80 ms；16 KB 箱子每箱 1 条，等 55 ms（20 条/秒）或 485 ms（2 条/秒）；2 MB 默认配置：失败 5，抛出 0 |
| 5 | 每条约 1880 字节，合成数据 | zstd 每箱 1 / 11 / 201 条 → 2.8 / 5.5 / 6.3 倍；多花的 CPU：zstd-3 约 514 ms，zstd-9 约 1830，gzip 约 2223；3.6.2 写级别 9 仍是 6.4 倍 |
| 7 | 1 分区 3 副本，kafka-3 用 netem 慢 300 / 30 ms；每秒 2000 条 × 约 400 字节，16 KB 箱子，在途 5 | 平时 p50 3.3 / 4.6 / 6.1 ms；慢 300 ms `acks=all`：每秒 139 条，确认 17266 / 40001，回执卡 1.51 s、排队 92 s，ISR 不变；256 KB 仍 p50 34 s；`acks=1`：生产者不受影响，第 42 秒移出 kafka-3，之前 HW 卡住；慢 30 ms：p50 5.8 s（在途 1 吞吐几乎一样），256 KB 每请求 63 条、p50 180 ms |
| 8 | 时间 ÷ 10：每条 400 ms、interval 30 s、退避 0.5 s（或 5 s）；6 成员 2 分区，积压 600 条，3 轮 | 锁定：错开起跑 sleep / pause 3/3、none 2/3；同时起跑 睡 5 s 3/3、睡 0.5 s 2/3、pause 5 s 1/3、pause / none 0.5 s 0/3；`max.poll.records=50` 0/6 超时；用时 锁 124 s、没锁 134 s、不超时 123 s；每次超时重复 1 条；外加 80% 能力的流入：17 次超时、每轮净减约 13 条 |
| 9 | 时间 ÷ 10：每条 100 ms、一批 200 条、interval 60 s、session 12 s、心跳 300 ms；2 JVM × 2 成员、6 分区；滚动重启停 3 s；3 轮 | 静态 0 次 rebalance、重启那台停 5.4–8.7 s、另一台不停；d-range 4 次、d-coop 7 次（停都在 1 s 级）；积压：cooperative 被搬分区 48–64 s、range 5–6 s、静态 3.7–6.1 s；停 20 s > session：4 次、18–20 s，另一台 6–9 s；换名字：1 次、16–17 s、组里 6 人；撞名：0 次、旧的约 3 s 后 fenced；一批 70 s 批量提交：3 分钟 0 次提交成功，动态组变 Empty，静态组一直 Stable；3.6.2 一样 |
| 10 | 时间 ÷ 10：1000 条/s、每条约 1 KB，消费者跟得上；6 分区 1 成员，探针每 500 ms；3 轮 | 节拍 18 s：波峰 1.75–1.80 万、谷底 19–41；12 分区 / 2 JVM × 2 成员：波峰一样，12 分区时单分区 3.4k → 1.9k；自动 5 s：4.5k–4.97k；每批：最大 57–699；真实滞后全程 < 1000；节拍前 1 s kill -9：重放 16,939–17,010，6.6–6.9 s 拿回分区，7.2–8.4 s 追平，已提交位点杀后约 19 s 才动、LAG 最高 3.56–3.60 万；自动提交下 kill -9（提交后 0.3 s）：重放 332–477 |
| 11 | kafka-clients 4.2.1、broker 4.3.1；A：1 分区空闲，A 一批 40 s、interval 15 s；B：实验 8、9 的条件（848 心跳 5 s、session 45 s）；C：1 成员 3 分区、每条约 1 KB；3 轮 | 迟到提交两种都拒；盲目重提 classic 5 次 / 约 510 ms、848 1 次 / 约 110 ms 成功，书签 600 → 200；848 杀后 41–47 s 才接手（classic 6 s session 约 5 s）；848 配 session / 心跳 / 分配器 `ConfigException`；风暴 0/9 锁定、超时 8、重复 7–8，用时 155–162 s（同时起跑 134–136 s）；平稳滚动 848 停 2.8–4.1 s（classic 默认 0.8–3.1 s）；积压滚动 848 FENCED 2 / 7 / 1、组 66–122 s 才稳、重复 1–10（classic 3–6 s、0）；fetch：`max.poll.records` 500 / 5 都是 25 次 fetch；10 条/s 设 64 KB 延迟约 260 ms；5000 条/s 设 64 KB 请求 180 → 61 次/s、p99 8–11 → 20–37 ms |
| 6 | 1 分区，`request.timeout.ms` 300；B 组回执晚 400 ms；E 组 3 节点、`min.insync.replicas` 每 0.2 秒 3/2 切 | 关幂等：重复 30；开幂等：重复 0（两遍都 0 失败、5 行超时 WARN）；过期 1 秒：失败 322 / 315 > 缺 295 / 286；E 组关幂等在途 5：重复 408、乱序 259，在途 1：重复 58、乱序 0，开幂等：0 / 0 |

## 4. 连回生产：要核对的清单

| 核对什么 | 在哪看 | 对应 |
|---|---|---|
| 实际的 `batch.size`、`linger.ms`、`compression.type`、`enable.idempotence`、`acks` | 启动日志 `ProducerConfig values`（公用配置可能已改成 16 MB / linger 2000，以日志为准） | 四个后果是否存在 |
| broker `message.max.bytes`、topic `max.message.bytes` | `kafka-configs --describe` | 箱子上限（实验 2、4） |
| 有没有走过超限路径 | 日志搜 `MESSAGE_TOO_LARGE`、`splitting and retrying`、`OUT_OF_ORDER_SEQUENCE_NUMBER` | 实验 2 |
| 内存是否吃紧 | 指标 `bufferpool-wait-ratio`、`buffer-exhausted-total`、`buffer-available-bytes` | 实验 1 |
| 线程池是否在丢 | 日志 `thread pool was fulled` | 实验 1，静默丢数 |
| 分区是否倾斜 | 各分区写入速率、Flink subtask 忙闲 | 实验 3 |
| 有没有超大消息被拦 | 回调里有没有记录或计数；日志 grep `RecordTooLargeException` 看原文（`max.request.size configuration` 改客户端，`the server will accept` 改 topic） | 实验 4 |
| 压缩配置是否生效 | 启动日志搜 `supplied but are not used`（INFO）；`ProducerConfig values` 里有没有这一项；topic `compression.type` 是不是 `producer` | 实验 5 |
| 压缩 CPU 花在哪 | profiler 看调 `send()` 的业务线程，不只看 `kafka-producer-network-thread` | 实验 5 |
| 幂等实际开没开 | 启动日志 `enable.idempotence =` 和 `Idempotence will be disabled`（都是 INFO）；日志只收 WARN 时看配置：写了 `acks=1` / `retries=0` / 在途 > 5、又没明说 → 关 | 实验 6 |
| 有没有在重发 | 日志搜 `Got error produce response … retrying`，按 `Error:` 后的错误码分 | 实验 6 |
| 业务有没有「失败就补发」 | 看回调里的处理；补发会造成重复，要消费端按业务唯一键去重 | 实验 6 |
| 有没有慢副本拖住 `acks=all` | 生产者 `record-queue-time-avg/max`、`buffer-available-bytes`、自己记的 send→回调耗时；broker `UnderReplicatedPartitions` 不会响，要逐台查 follower | 实验 7 |
| 消费者一批会不会超过 interval | `max.poll.records × 每条耗时` 对 `max.poll.interval.ms`（批量消费服务 现在 200 × ? 对 600 s，每条要 < 3 s；事故时 4 s 来自 2 次同步发送 × linger 2 s） | 实验 8 |
| 组有没有在风暴 | 日志 `consumer poll timeout has expired`、`UNKNOWN_MEMBER_ID from OFFSET_COMMIT`、`CommitFailedException`；组状态是否长期 `PreparingRebalance` | 实验 8 |
| 静态成员发布会不会退回 rebalance | 一台重启是否 < `session.timeout.ms`（批量消费服务 120 s）、主机名和 IP 是否不变（固定主机 不变）；日志有没有 rebalance、`FencedInstanceIdException` | 实验 9 |
| 批量 ack 一批会不会超 interval | 每批 total 的最大值对 600 s；lag 不降但组一直 Stable 就是它；日志 `skip DLT and rely on redelivery` 反复出现 | 实验 9 |
| 两台负载是否平时就 2:1 | 11-28 核过：topic 3 分区，range 按名字排序 机器 1 拿 p0、p1，机器 2 拿 p2、另一个成员空闲，负载约 2:1；高峰余量约 10 倍 | 实验 9 |
| 积压告警是不是假的（Flink 按 checkpoint 提交） | 波峰 ≈ 速率 × checkpoint 间隔（某 Flink 作业 峰时约 61M > 阈值 50M）；告警改看比间隔长的窗口里的最小值（5 分钟 Min）；扩分区、扩并行度不改幅度 | 实验 10 |
| failover 后 LAG 是否冲到约 2 倍波峰（推论） | 一次真实 failover 前后的 `MessageAccumulation`；下游有没有重放造成的重复行 | 实验 10 |
| 提交失败的处理有没有「再提一次」 | 代码里 `CommitFailedException` 的 catch / recoverer；要补提必须先查 `consumer.assignment()` 还有没有这个分区 | 实验 11 |
| 将来升级 KIP-848 前 | 配置里删掉 `session.timeout.ms`、`heartbeat.interval.ms`、`partition.assignment.strategy`（否则起不来）；每批耗时要远小于 `max.poll.interval.ms` 的一半；死成员 ≥ 45 s 才发现 | 实验 11 |
| `fetch-latency-avg` 告警 | 它包含 broker 等数据的时间，空闲 topic 上 100–500 ms 正常；`fetch.min.bytes` 只在大流量时调 | 实验 11 |
| 补数据 | 停组 → 组状态 `Empty` → `--reset-offsets --dry-run` → `--execute` → 重启 | 实验 0 |

建议配置：`batch.size` 256 KB（低于 broker 上限）、幂等开（核对没被悄悄关）、在途保持 5、`send()` 挂回调并计数告警；不为了调 zstd 级别去升客户端；生产者监控加排队时间和缓冲区余量（实验 7），有慢副本时先适度调大 `batch.size` 止血、再修或换慢机器；消费者让一批处理时间留足余量地小于 `max.poll.interval.ms`，别指望换退避方式治风暴（实验 8）；批量提交时尤其要留余量，超了会整组不前进、组状态还正常；用了静态成员就别再换 cooperative，积压时更糟（实验 9）；按 checkpoint 提交位点的作业，积压告警看窗口最小值（波谷），别靠扩分区、扩并行度消告警（实验 10）；提交被拒就跳过、靠重投，别盲目重提；升级 848 不是治风暴的办法，长批时反而更糟；调小 `max.poll.records` 不用担心多发请求（实验 11）。

## 5. 没测、别当结论的

- **生产上会不会触发**：线程池丢数（实验 1）、箱子超限（实验 2）、分区倾斜有多少来自粘性分区（实验 3），都是候选机制，没坐实。
- **原因没查实的现象**：幂等开时序列号为什么对不上、3.6.2 为什么有时轻有时重（实验 2）；B 为什么装一两条就被带走（实验 3）；zstd 级别 9 时发送线程 CPU 也翻倍（实验 5）；`min.insync.replicas` 切到 3 时已写入的请求为什么卡到超时（实验 6）。
- **只来自源码或配置含义**：内存用完后的两步失败（实验 1）；大箱子不从内存池拿（实验 4）；估计值的 1.0 / 0.005 / 0.05 / 1.05（实验 5，实测只对上了现象）；3.6.2 明写幂等 + 在途 6 启动报错（实验 6）。
- **实验 7 只推、没测的**：`acks=1` 丢已确认数据（没杀 leader）；在途 10；ISR 检查周期 15 秒；慢 300 ms 时复制带宽被 64 KB 接收缓冲区卡住（数字对得上，用户决定不验证）；`b-all-256k` 单次和预演差得多，只看方向。
- **实验 8 只在实验里成立的**：心跳没缩放，pause / none 同时起跑不锁、「锁定快约 10 s」不能搬到生产；只测了 6 成员 2 分区（现在是 4 成员 3 分区，11-28 核实）；spring-kafka 本体和 3.6.2 没跑；「36 条死循环 3 小时」仍没解释。
- **实验 9 没测的**：spring-kafka 本体（批量 ack 提交失败路径只读了源码）；3.2.3（最接近的是 3.6.2）；实验按 6 分区做（生产是 3 分区，11-28 核实）；优雅停时批量 ack 的半批（`shutdownTimeout`）；cooperative + 静态成员；积压的两个离群值（26.6 s、6.6 s）原因没查。
- **实验 10 没测的**：Flink 本身（用组成员 + 墙钟节拍模拟，Flink 用 `assign()`、提交屏障时刻的快照，谷底比实验高）；failover 后约 2 倍波峰是推论；5 分钟 Min 规则没在生产数据上回放；自动提交的重放范围（三轮杀的相位都一样）；成员各自计时的对照、优雅停对照。
- **实验 11 没测的**：spring-kafka 本体（盲目重提是仿写的错误做法）；classic→848 在线迁移；848 让出分区的时限 = `max.poll.interval.ms` 只在 60 s 一个值上看到；848 poll 超时晚到约 5 s 的原因；实验 9 d-coop-busy 48–64 s 与这次默认值 5–6 s 的差异；风暴、滚动和实验 8、9 是跨条件对比（三条线并行、轮次相隔约 9 小时）；`max.partition.fetch.bytes`、跨机器网络、压缩。
- **数据是合成的**：所有压缩比、开压缩后内存能撑多久，都不能当生产的数。
- **没测的一侧**：broker 重压的 CPU、消费者解压的 CPU、超过 1 MB 的消息消费者能不能读。

## 6. 自测题（先答再展开）

**实验 0**

1. 一个组配了 `latest`，第一次启动后一条没读就退出了。之后改成 `earliest` 重启，能读到历史数据吗？
<details><summary>答案</summary>不能。第一次启动时位置已定在末尾，约 5 秒后提交成了书签。有书签时 `auto.offset.reset` 不起作用，只能停组后 `--reset-offsets --to-earliest`。</details>

2. `auto.offset.reset` 在哪两种情况下起作用？
<details><summary>答案</summary>没有书签；书签越界（指向的数据已被保留期删除）。</details>

**实验 1**

3. `buffer.memory` 128 MB、`batch.size` 64 MB，每箱平时只装 320 KB。内存利用率大约多少？为什么一慢就卡？
<details><summary>答案</summary>约 0.5%。只有 2 个货位，一个在路上等确认、一个在装，新箱子就没地方放；一个 320 KB 的箱子也占一整格 64 MB。</details>

4. `max.block.ms` = 10 秒，`send()` 一定会卡 10 秒吗？超时后异常从哪里出来？
<details><summary>答案</summary>不一定，它是上限，货位腾出来就结束等待（实测 3.1 秒、6.4 秒）。超时后 `BufferExhaustedException` 走回调，`send()` 正常返回一个失败的 Future，不抛异常。</details>

5. 发送线程池是「有界队列 + 丢弃」，broker 持续慢时，为什么回调和 Kafka 指标都发现不了丢数？
<details><summary>答案</summary>任务在线程池里就被丢掉了，根本没调用 `send()`，消息没到 Kafka 客户端。唯一的痕迹是拒绝策略打的日志。</details>

**实验 2**

6. broker 完全正常，64 MB 为什么还会被拒？被拒的箱子有多大？
<details><summary>答案</summary>启动拉元数据停顿约 200 ms，之后一口气放进约 700 条，linger 还没到，`batch.size` 又拦不住，全进一个箱子，约 1.4 MB，超过 1 MB 上限。被拒的不是 64 MB 的箱子。</details>

7. 3.6.2 和 4.2.1 拆一个 1.4 MB、`batch.size` 64 MB 的箱子，结局有什么不同？
<details><summary>答案</summary>3.6.2 一直按 64 MB 拆，等于没拆，一直被拒到 120 秒过期；4.2.1 第二次起目标减半，拆成约 0.7 MB 后被接收。</details>

8. 「丢了 36%」这个说法对吗？丢失量由什么决定？
<details><summary>答案</summary>不对。丢的是约一个 64 MB 箱子（约 3.6 万条），因为粘性分区要写满 `batch.size` 才换走。30 秒共发 10 万条才显得是 36%，跑 10 分钟约 1.8%。</details>

**实验 3**

9. `small` 和 `flat-out` 的 `batch.size` 一样（256 KB），前者每秒 3400 条，后者不限速。为什么段长差一倍？
<details><summary>答案</summary>越过门槛的那条进了新箱子 B。`small` 的 sender 有空，B 装一两条就被带走，队列空了就换，约 1 倍；`flat-out` 的 sender 忙不过来，B 一直装到满才换，正好 2 满箱。</details>

10. `batch.size` 和字节速率不变，每条大 10 倍。一段的条数、字节数、段数怎么变？
<details><summary>答案</summary>条数约 1/10，字节数和段数基本不变。换分区只看字节，字节速率也没变。</details>

11. `batch.size` 64 MB、3 MB/s、`linger.ms` 50，一个实例在一个分区上停多久？为什么有时会看到翻倍？
<details><summary>答案</summary>约 21 秒（64 ÷ 3）。箱子都是 linger 发走的，所以单段是 1 倍。翻倍是随机连续两次选中同一个分区。</details>

**实验 4**

12. `batch.size` 16 KB，一条 95 KB 的消息会被拒吗？每秒 20 条、`linger.ms` 1000 时，每条大约等多久？
<details><summary>答案</summary>不会被拒，单独装一箱（单条上限是 `max.request.size`，默认 1 MB）。约 50 ms：箱子要等下一条进来、放不下才算满，下一条 50 ms 后就来，比 linger 先到。实测 55 ms。</details>

13. `batch.size` 256 KB，每条约 95 KB，每秒 20 条，`linger.ms` 1000。每箱几条？每条平均等多久？
<details><summary>答案</summary>2 条（256 ÷ 95 ≈ 2.7，往下取整）。第 2 条放进去时箱子还不算满，100 ms 时第 3 条放不下才发走。第 1 条等 100 ms，第 2 条等 50 ms，平均约 75 ms（实测 80 ms）。</details>

14. 一条 2 MB 的消息，默认配置，业务代码只用 `try/catch` 包住 `send()`，不挂回调。会看到什么？
<details><summary>答案</summary>什么都看不到。`RecordTooLargeException` 在 `send()` 里被发现，但交给回调和 Future，`send()` 正常返回，`catch` 进不去，消息静默丢了。</details>

15. 日志里看到 `RecordTooLargeException`，怎么判断改哪边？开了 zstd、压缩后只有 0.23 MB 的 2 MB 消息，默认配置能发出去吗？
<details><summary>答案</summary>看原文：提到 `max.request.size configuration` 的是生产者拦下的，改客户端；`the server will accept` 是 broker 拒收的，改 topic `max.message.bytes`。zstd 那条发不出去：生产者按压缩前的 2 MB 判断；调大 `max.request.size` 后能发，broker 按压缩后的约 0.23 MB 判断，收下。</details>

**实验 5**

16. zstd，每条约 1880 字节，消息互不相同。每箱 1 条压缩比 2.8 倍、11 条 5.5 倍、201 条 6.3 倍。为什么条数多了 18 倍，压缩比只涨一点？每箱 2000 条大约多少，怎么算？
<details><summary>答案</summary>第 1 条要把字段名原样写一遍（起步价，约 380 字节），之后每条只多约 300 字节的独有内容。11 条时起步价已摊到每条约 35 字节，再摊也省不了多少。2000 条：压完 ≈ 380 + 300 × 2000 = 600380 字节，压缩前 3760000 字节，约 6.3 倍。天花板 = 1880 ÷ 300 ≈ 6.3，越不过去。</details>

17. zstd，`batch.size` 16 KB，每条放进箱子约 1890 字节，每秒 2000 条，`linger.ms` 1000。刚启动的生产者每箱几条？之后怎么变，为什么？磁盘上的箱子能到 16 KB 吗？
<details><summary>答案</summary>开头 8 条，和不压缩一样：`batch.size` 比的是估算的压缩后大小 = 压缩前 × 估计值 × 1.05。1.05 是固定余量，会变的是估计值，从 1.0 起步。每发走一箱估计值降 0.005，约 160 箱后涨到 46 条；估过头时一次涨至少 0.05，掉回 35 条，于是在 35~46 之间锯齿。到不了 16 KB，实测中位约 11400、最大 14195 字节。宁可保守：估得太乐观箱子可能超过 broker 上限被拒，估得太保守只是多发几箱。</details>

18. 开了 gzip 后 CPU 高，profiler 该看哪个线程？升客户端把 zstd 级别从 3 调到 9 值不值？
<details><summary>答案</summary>看调 `send()` 的业务线程，压缩是往箱子里放消息时做的；只看 `kafka-producer-network-thread` 会漏掉大头。不值：级别 9 压缩比只高 14%（7.3 比 6.4，体积小约 12%），压缩多花的 CPU 约 3.5 倍。级别数字不能跨算法比；gzip 更费 CPU 的证据是实测（2223 比 514 ms），不是「级别 6 比 3 高」。</details>

19. 3.6.2 的服务配置里加了 `compression.zstd.level=9`，发送一切正常，怎么确认生效没有？topic `compression.type=gzip`、生产者发 zstd，磁盘上是哪种？
<details><summary>答案</summary>没生效，实际还是级别 3。启动日志只有一条 INFO：`These configurations '[compression.zstd.level]' were supplied but are not used yet.`（日志只收 WARN 以上就看不到），`ProducerConfig values` 清单里也没有这一项。磁盘上是 gzip，broker 解压后重压了；生产者到 broker 的网络上还是 zstd。</details>

**实验 6**

20. 开着幂等，broker 账本里最近 5 箱是 0～4 … 20～24。来了 25～29、10～14、30～34（25～29 还没到），各怎么处理？回调各收到什么？
<details><summary>答案</summary>25～29 正好是下一号，写入，回调成功。10～14 收过，不写，回成功并带当初的 offset。30～34 跳号，broker 回 `OUT_OF_ORDER_SEQUENCE_NUMBER`；生产者当可重试错误，等 25～29 补上后重发，对上号就收下，回调最后是成功。broker 回错误码 ≠ 回调失败。</details>

21. 关着幂等、在途 5，路上 4 箱 A（1～3）B（4～6）C（7～9）D（10～12）。（X）四箱都被 `NOT_ENOUGH_REPLICAS` 退回后重发成功；（Y）四箱都已写入、回执全部超时后重发。磁盘顺序各是什么，有没有重复、乱序？
<details><summary>答案</summary>退回的箱子从最早的开始一箱箱塞回队头，所以整箱倒序、箱内不动。X：10 11 12 ｜ 7 8 9 ｜ 4 5 6 ｜ 1 2 3，不重复，乱序 9 条。Y：1～12 ｜ 10 11 12 ｜ 7 8 9 ｜ 4 5 6 ｜ 1 2 3，重复 12 条，乱序 0（乱序只看第一次出现）。实测 `e-off5` 两种都见到了。</details>

22. 线上 3.6.2，配置写了 `acks=1`，没写 `enable.idempotence`，每天几十行 `retrying … REQUEST_TIMED_OUT`，回调没有失败。会不会有重复？怎么确认幂等开没开？
<details><summary>答案</summary>会。没明说幂等、又写了 `acks=1`，幂等被悄悄关掉，broker 不对号，写了但回执超时的箱子重发会写第二遍。确认：启动日志 `Idempotence will be disabled because acks is set to 1` 和 `ProducerConfig values` 里 `enable.idempotence = false`，两行都是 INFO；日志只收 WARN 时，按配置推规则就知道是关的。明写 `enable.idempotence=true` 加 `acks=1` 才会启动报错。</details>

23. 开着幂等，回调里有 300 条 `TimeoutException`。磁盘上缺多少？业务对这 300 条各再 `send()` 一次会怎样？同事说「关幂等、在途改成 1 就不重不乱」，对吗？
<details><summary>答案</summary>缺 0～300：缺的拿不到成功回执，都在这 300 条里；但有的写进去了只是回执太晚。补发拿新流水号，真缺的被补上，写了的那部分变成重复，要靠消费端按业务唯一键去重。在途 1 只治乱序，回执超时只要一箱就会重复（`e-off1` 重复 58）；该做的是开幂等、在途保持 5。</details>

**实验 7**

没另说：1 分区 3 副本，`min.insync.replicas` 2，`linger.ms` 5，每条约 400 字节，`delivery.timeout.ms` 2 分钟，`buffer.memory` 32 MB。

24. 平时 `acks=1` 和 `acks=all` 的确认延迟差多少？为什么不会翻倍？ISR 是 1,2,3、`min.insync.replicas` 2 时，`acks=all` 等几个副本？
<details><summary>答案</summary>差约 1～2 ms（4.6 → 6.1 ms）。5 ms 里约 3 ms 是 linger 等待，broker 只占一两毫秒；`acks=all` 只多一轮复制，follower 的 fetch 一直挂在 leader 那里，数据一到就取走。等 3 个：ISR 有几个等几个，`min.insync.replicas` 只是下限。</details>

25. 一台 follower 慢 50 ms，一轮约 52 ms；`acks=all`、16 KB 箱子（约 40 条）、在途 5，每秒 1000 条发 60 秒。每秒最多确认多少？会积压吗、会过期吗？单请求回执多少？在途改 1 呢？
<details><summary>答案</summary>40 ÷ 0.052 ≈ 770 条/秒 < 1000，积压约 230 条/秒；确认完约 78 秒，最后一条等约 18 秒，不过期，p50 约 9 秒。回执 ≈ 5 × 52 ≈ 260 ms。在途 1：每秒确认几乎不变，回执降到约 52 ms，等待只是从 broker 门口挪回生产者内存。</details>

26. 接上题，`batch.size` 调到 256 KB，每请求大约几条？p50 在哪一档？
<details><summary>答案</summary>每请求 ≈ 1000 × 0.052 ≈ 52 条（箱子装多少由两次发送之间进来多少决定），不积压；p50 ≈ 半轮 + 5 轮 ≈ 300 ms，几百毫秒。前提是一个请求一个来回传得完（约 21 KB，远小于 64 KB）。</details>

27. 一台 follower 每次取数晚 300 ms。`acks=all` 时 ISR 变不变？`acks=1` 时为什么约 40 秒才移出？`acks=1` 时谁受影响？
<details><summary>答案</summary>`acks=all` 不变：leader 只能以它的速度收数据，它每次都取完，一直算追平。`acks=1`：leader 照收每秒 2000 条，它每秒只复制约 410 条，开始约 1 秒后就再没追平；再等满 30 秒加检查间隔（推测 15 秒一次），实测第 42 秒移出。受影响的是消费者：移出前 HW 卡在它的位置，消费者读不到新消息。</details>

28. 接上题 `acks=all`、16 KB、每秒 2000 条：`request-latency-avg`、`record-queue-time-avg`、`buffer-available-bytes`、`record-error-rate`、`UnderReplicatedPartitions`，哪些前 10 秒就报、哪些两分钟后、哪些不报？
<details><summary>答案</summary>前 10 秒：排队（第 5 秒 1.8 s）、缓冲区余量（一路往下掉）；`request-latency-avg` 也会跳到约 1.5 s，但卡住不涨，会低估。约两分钟后：失败（第 125–130 秒，然后成片）。不报：`UnderReplicatedPartitions`（ISR 一直 1,2,3）。</details>

29. 线上 `acks=all` 因一台 follower 变慢、确认延迟几秒。同事提：在途 5 → 10；改 `acks=1`；`batch.size` 调到 64 MB。各有没有用？你怎么做？
<details><summary>答案</summary>在途 10：没用（同一连接串行，吞吐只看每请求条数 ÷ 一轮），超过 5 还让幂等失效。`acks=1`：生产者恢复，代价是 leader 挂了会丢已确认数据、要关幂等、消费者仍可能被 HW 拖。64 MB：方向对、量错，需要的只是「每秒条数 × 一轮」那么大，64 MB 带来实验 1、2 的问题，256 KB 级就够，慢太多时多大都救不了。做法：适度调大 `batch.size` 止血，用排队时间定位、到 broker 逐台查慢副本，修好或换掉，再把 `batch.size` 改回来。</details>

**实验 8**

没另说：classic 协议，6 成员 2 分区，逐条处理、每条 `commitSync`，`max.poll.records` 500，心跳 3 s、`session.timeout.ms` 45 s。

30. 每条 4 s、一批 77 条、`max.poll.interval.ms` 300 s。谁发现超时、谁离组？之前提交的位点算不算数？重复几条？
<details><summary>答案</summary>主人自己的心跳线程在约 300 s（第 75 条左右）打 WARN `consumer poll timeout has expired`、主动 LeaveGroup。手上那条提交抛 `CommitFailedException`、分区 lost，被下一任重做，重复 1 条。之前每条都提交成功（`PreparingRebalance` 期间提交也成功），下一任接着做。</details>

31. 「击鼓传花」为什么一旦开始就停不下来？什么时候停？
<details><summary>答案</summary>锁住后，每次 rebalance 都由被踢的成员回来报到挑起；新主人正忙，组在 `PreparingRebalance` 里等它一整个 interval。它超时离组时，其余成员早在 JoinGroup 里等着，这一代当场完成，它又没赶上。积压降到一批 < interval、主人不再超时，才停。</details>

32. 2.8 的 `FixedBackOff(5 s)` 睡眠退避换成 2.9 的 `ContainerPausingBackOffHandler`，或者提交失败不重试（「提交失败不重试」修复），能治风暴吗？
<details><summary>答案</summary>不能。睡 5 s 每次都锁（3/3）；pause / 不重试只让主人回来得快一点，错开起跑时照样锁（sleep、pause 3/3，none 2/3），锁住后没解开过；生产每条 4 s 比心跳还长，赛跑多半也赢不了。治本是 `max.poll.records × 每条耗时 < interval`，留余量。</details>

33. 锁定的组比不锁定的慢多少？风暴的真实代价是什么？
<details><summary>答案</summary>几乎不慢（600 条：锁 124 s、没锁 134 s、不超时 123 s；没锁的反而慢，是每轮多等约 3 s 重新报到，生产 interval 300 s 时约 1%）。代价：每次超时重复 1 条；组 70%–95% 时间不在 Stable，监控会乱；只有 2 个成员干活；撑多久由积压决定，流入接近能力时拖很久。</details>

34. poll 超时、`kill -STOP`、rebalance 超时：分别谁让成员离组？多久？客户端日志看到什么？
<details><summary>答案</summary>poll 超时：自己的心跳线程，距上次 `poll()` 满 interval，有 WARN，主动 LeaveGroup。心跳停：broker，满 `session.timeout.ms`（45 s），冻着时没日志，解冻后 `UNKNOWN_MEMBER_ID from HEARTBEAT response`。rebalance 超时：broker 在入组阶段结束时移出没来报到的成员，没有 WARN，下次提交见 `UNKNOWN_MEMBER_ID from OFFSET_COMMIT response`。</details>

35. 批量消费服务 现在 `max.poll.records` 200、`max.poll.interval.ms` 600 s、4 成员 3 分区（原写 6，11-28 更正）。安全吗？要核对什么？
<details><summary>答案</summary>每条 < 3 s 才安全（600 ÷ 200）；事故时每条约 4 s（2 次同步发送 × linger 2 s），那样一批 800 s 照样超时。核对现在的 linger 和每条监听耗时，日志里有没有 poll 超时、`UNKNOWN_MEMBER_ID from OFFSET_COMMIT`、频繁 rebalance。4 成员 3 分区下有 1 个闲着的成员，击鼓传花没测，但超时和重复照样会有。11-28 生产实测每批约 2 s、max 2.9 s，离 600 s 很远。</details>

**实验 9**

没另说：classic 协议，4 成员（a-1、a-2、b-1、b-2）6 分区，range，`max.poll.records` 200，每条 100 ms，`max.poll.interval.ms` 60 s，`session.timeout.ms` 12 s，心跳 300 ms，每条 `commitSync`，平稳负载，停机 3 s。

36. range 怎么分这 6 个分区？重启 a、重启 b 各停几个分区？动态成员时没重启的那台受不受影响？
<details><summary>答案</summary>按名字排序切块：a-1 p0p1、a-2 p2p3、b-1 p4、b-2 p5；重启 a 停 4 个，重启 b 停 2 个。动态 range 是 eager，a 离开、回来各一次 rebalance，b 每次都交出全部分区，a 不在时 3/3 切、p4 从 b-1 搬到 b-2 再搬回；平稳时只停不到 1 s。</details>

37. 静态成员，a 停 3 s 同名重启：几次 rebalance？谁停、停多久？组里几个成员？积压时呢？
<details><summary>答案</summary>0 次，generation 不变；a 关闭不发 LeaveGroup，12 s 内同名回来直接拿回 p0–p3。a 的分区停 5.4–8.7 s（停机 + 优雅停 + 启动报到），b 不停；组里一直 4 人。积压时也只停 3.7–6.1 s：没有 rebalance 就没有栅栏。</details>

38. 动态成员、积压（一批 20 s），range 和 cooperative 滚动重启，被搬分区谁停得久？为什么？
<details><summary>答案</summary>cooperative 48–64 s，range 5–6 s。cooperative 回来要两轮 rebalance（先交出、再分给 a），每轮都等 b 做完手上那批（各约 21 s）；range 只一轮，b 在栅栏前继续做代管的分区，等的是 a2 闲着。没搬的分区两种都不停。</details>

39. 静态成员：停机 20 s（> session 12 s）、重启后换名字、同名起第三个 JVM，各会怎样？
<details><summary>答案</summary>超时：过期后 rebalance、b 接手，a 回来再一次，a 的分区停 18–20 s，b 也停 6–9 s。换名字：新名字报到触发 rebalance，旧名字不来，组卡到旧名字过期，一度 6 人，a 停 16–17 s、b 停 6–7 s。撞名：新的顶替，旧的约 3 s 后 `FencedInstanceIdException` 退出，不 rebalance。</details>

40. 一批 70 s > interval 60 s，一批提交一次、失败不重试靠重投。动态、静态各会怎样？进度？怎么发现？
<details><summary>答案</summary>两种都一次没提交成功，反复做同一批。动态：全部超时离组、组变 Empty、2–3 次 rebalance。静态：WARN 照打但不离组，同代拿回原分区，组一直 Stable、0 次 rebalance。发现靠 lag 不降、提交位点不动、日志里反复的 poll 超时和提交失败；看组状态的告警不响。实验 8 每条提交时只重复 1 条、进度前进。</details>

41. 批量消费服务（静态成员 120 s、range、2 × 2 成员、3 分区（原写 6）、批量 ack、200 × 600 s、固定主机）：正常发布怎样？什么时候出事？要不要换 cooperative？
<details><summary>答案</summary>重启 < 120 s、名字不变时 0 次 rebalance，只停重启那台的分区（机器 1 停 p0、p1，机器 2 停 p2，生产实测 23–28 s）。重启超过 120 s 或换 IP 才退回 rebalance。最大风险是每条 > 3 s 时一批超 600 s，整组不前进、组状态却正常。不换 cooperative：静态成员已不 rebalance，退回时积压下更糟。核对每批 total 最大值、两台负载是否 2:1、`shutdownTimeout`。</details>

**实验 10**

没另说：单节点，6 分区，1000 条/s、每条约 1 KB，消费者处理不耗时（读得跟得上），探针每 500 ms 采一次已提交位点和日志末尾。

42. 1 个成员，每 18 s 按墙钟提交一次全部 position。工具 LAG 什么形状？波峰、谷底大约多少？真实滞后呢？
<details><summary>答案</summary>锯齿：两次提交之间按 1000 条/s 直线涨，节拍一到掉回去。波峰 ≈ 1000 × 18 = 1.8 万（看到 1.75–1.80 万，探针最多晚 500 ms），谷底 19–41。真实滞后（日志末尾 − position）一直接近 0（最大几百，是 200 ms 记一次的精度）。锯齿只在「已提交位点」口径里，是假积压。</details>

43. 改成每批 `commitSync`、自动提交（5 s），LAG 各什么样？提交方式影响读的速度吗？
<details><summary>答案</summary>每批：没有锯齿，最大 57–699、中位数 0–5。自动：锯齿，波峰 4.5k–4.97k（≈ 1000 × 5 s），平均间隔 5.00 s。真实滞后三种一样，提交只改 broker 上的书签。</details>

44. 分区 6 → 12，或成员 1 → 4（2 JVM × 2，统一节拍）：总波峰变不变？单分区呢？成员各自计时呢？
<details><summary>答案</summary>总波峰都不变（1.75–1.80 万）：幅度 = 总速率 × 间隔。12 分区时单分区从约 3.4k 降到约 1.9k，但告警看总和。成员各自计时、相位错开时总和会变平，看起来像降了峰值（没跑）；Flink checkpoint 全局统一，相当于统一节拍。</details>

45. 节拍前约 1 s `kill -9`，6 s 后起新进程（session 6 s）：重放多少？多久拿回分区、追平？工具 LAG 最高多少、为什么？
<details><summary>答案</summary>重放 16,939–17,010 ≈ 1000 × 17 s，新进程从已提交位点读。杀后 6.6–6.9 s 拿回分区（组已 Empty），7.2–8.4 s 真实滞后 < 1000。已提交位点从杀前约 17 s 到杀后约 19 s 没动（旧进程没赶上节拍，新进程等下一个节拍），LAG ≈ 1000 × 36 s ≈ 3.6 万。刚重启时工具 LAG 最不可信。</details>

46. 自动提交（5 s）下 `kill -9`，重放多少？优雅停呢？
<details><summary>答案</summary>重放 = 速率 × 距上次自动提交，最坏约 5000、平均约 2500；这次三轮都在提交后 0.3–0.4 s 被杀，重放 332–477（范围没测）。自动提交时 `close()` 会提交一次，`kill -9` 跳过它（优雅停没测）。杀后 LAG 冲到约 1.2 万（新进程 5 s 后才第一次提交），真实滞后约 7 s 就追平。</details>

47. 某 Flink 作业：checkpoint 180 s 提交位点，日均 24.9 万条/s、峰时 33.7 万条/s，阈值 50M。为什么峰时必报？扩并行度、扩分区有用吗？怎么改？failover 后呢？
<details><summary>答案</summary>波峰 ≈ 33.7 万 × 180 s ≈ 61M > 50M，真实滞后为 0 也报。扩并行度、扩分区不改幅度。改口径看比 180 s 长的窗口最小值（5 分钟 Min、阈值 30M，看谷底）；缩 checkpoint 有 flush 代价，最多 120 s，单靠它不够。failover（推论）：从 checkpoint 重放 ≤ 180 s；恢复后第一个 checkpoint 再过约一个间隔才完成，LAG 可能到约 2 倍波峰，真实滞后早已追平。</details>

**实验 11**

没另说：kafka-clients 4.2.1、broker 4.3.1 单节点；848 = `group.protocol=consumer`，broker 默认心跳 5 s、session 45 s。

48. 成员一批 40 s、interval 15 s，做完去提交被拒。classic 和 848 下各是谁拒的？书签动了吗？
<details><summary>答案</summary>classic 是客户端自己拒（「not part of an active group」），请求不发；848 发到 broker，回 `UNKNOWN_MEMBER_ID`。都抛 `CommitFailedException`，书签不动。</details>

49. 接上题，抓住异常、`poll()` 重新入组后再提同一个位点，一直提到成功。分区早被别人处理完、提交到 600。会怎样？
<details><summary>答案</summary>两种协议都成功：classic 先被 `RebalanceInProgressException` 挡 4 次，第 5 次（约 510 ms）成功；848 第 1 次（约 110 ms）成功。成功时手上分区都是 `[]`，broker 只查身份和 generation / epoch，不查归属。书签 600 → 200，接手的人不再提交就一直停在 200，下次换主人重做 400 条。补提前必须查 `assignment()`。</details>

50. 848 下想把 session 设成 12 s：在客户端配、按组配，各会怎样？死成员多久被发现？
<details><summary>答案</summary>客户端配 `session.timeout.ms`（心跳、分配器同理）抛 `ConfigException`，起不来。按组配低于 `group.consumer.min.session.timeout.ms` 45 s 被拒，50 s 可以。`kill -9` 后 41–47 s 才有人接手（classic 6 s session 约 5 s）。</details>

51. 848 组 2 人 6 分区，加第 3 人：谁停、多久？classic eager range 呢？起步时又是什么样？
<details><summary>答案</summary>848 只收回 2 个分区（入组后约 4.5 s），新人约 5 s 后拿到，其余 4 个一直在处理；classic 6 个全交出，0.5 s 分完。848 起步时第一个心跳到的成员拿全部 6 个，约 11 s 才均分。每一步都按 5 s 心跳走。</details>

52. 实验 8 的风暴条件换成 848：会锁吗？超时、重复少了吗？为什么错开起跑慢 30 多秒？
<details><summary>答案</summary>0/9 锁定；poll 超时 8、重复 7–8、提交失败 7–8，和实验 8 一样。错开起跑 155–162 s（实验 8 124 s）：第一个成员拿走 p0、p1，从 p1 取了 200 s 的一批；p0 要等它下一次 `poll()`（poll 超时后）才交出，前 32–38 s 没人处理。同时起跑只慢约 10 s。848 去掉锁，去不掉「一批超过 interval」。</details>

53. 积压时滚动重启（一批 20 s、interval 60 s）：classic 和 848 各怎样？848 为什么会 FENCED？
<details><summary>答案</summary>classic busy-def 停 4.6–6.4 s（一次 21.2 s = 一整批），不重复。848：新目标下来后，要等这批做完的 `poll()` 才开始收回，这次 `poll()` 又拿一批；再下一次 `poll()` 才调 revoked。进入 RECONCILING 60.0 s（= `max.poll.interval.ms`）还没到目标就 FENCED，全部分区 lost，重新入组。3 轮 FENCED 2 / 7 / 1，组 66–122 s 才稳，重复 1–10。</details>

54. `max.poll.records` 500 → 5，读 60000 条：fetch 请求和 `poll()` 次数怎么变？
<details><summary>答案</summary>fetch 24–25 次不变（每次约 2.3 MB）；`poll()` 162 → 12038 次。调小它只是从缓冲切得更细，不多发请求。</details>

55. 10 条/s 的 topic 设 `fetch.min.bytes=65536`，再加 `fetch.max.wait.ms=100`；5000 条/s 设 64 KB。各怎样？`fetch-latency-avg` 能当网络延迟看吗？
<details><summary>答案</summary>10 条/s：等满 500 ms，2 次/s，平均约 263 ms、p99 约 517 ms；加 100 ms：9.6–9.8 次/s 一次没省，延迟约 60 ms（默认约 10 ms）。5000 条/s：180 → 61 次/s，p50 4 → 10 ms、p99 8–11 → 20–37 ms，停写尾巴等满 500 ms。`fetch-latency-avg` 包含 broker 等待（108 ms / 503 ms），不是网络延迟。</details>

**综合**

56. 用一句话说清：为什么 `batch.size` 设成 64 MB 是错的？
<details><summary>答案</summary>它同时让货位只剩 2 个（一慢就卡业务线程）、箱子能长过 broker 上限（一次停顿就可能丢一整箱）、每个分区要停约 10 秒（分区倾斜），而平时每箱只装几百 KB，大上限换不来任何好处。</details>

## 7. 材料在哪

- 各实验讲义：`deep/NN-*/notes.md`（0–11），结构相同（要点、我错过的点、结果速查、连回生产、没测的、自测题与讲评、材料在哪）。
- 脚本：`experiments/guided/`；运行日志：`notes/data/`；结论：`notes/stage-1.md`（生产者）、`notes/stage-2.md`（消费者，实验 8–11）。
