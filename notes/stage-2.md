# 阶段 2：消费者与组

日期：2026-11-20/21（E2.1–E2.3）、11-24（E2.4）、11-25（E2.5）、11-29（E2.6–E2.8）　环境：单节点 KRaft（`bootcamp-kafka`，`group.initial.rebalance.delay.ms=0`；11-29 起 broker 4.3.1），客户端 kafka-clients 4.2.1，classic 协议（E2.7 加 KIP-848 `group.protocol=consumer`）
原始输出：`notes/data/e2-*.txt`、`notes/data/e11-*.txt`（逐成员日志在 `runs/`，不进版本库：E2.4 `runs/e2-4-r{1,2,3}/`、E2.5 `runs/e2-5-r{1,2,3}/`、E2.6–E2.8 `runs/e11-r{1,2,3}/`）

---

## E2.1–E2.3 poll 超时、rebalance 风暴、心跳停

**假设**（设计稿原写法）：E2.1 一批超过 `max.poll.interval.ms` → 心跳线程离组；E2.2 睡眠式坏退避 → 「每 300 s 一轮，位点不前进，击鼓传花」，`pause()` + 继续 `poll()` 就不风暴；E2.3 `kill -STOP` → `session.timeout.ms` 后被踢。

**操作**：`experiments/guided/e2-1-poll-storm.sh`（14 个运行 × 3 轮），时间 ÷ 10：每条 400 ms、`max.poll.interval.ms` 30 s、退避 500 ms × 3（`*5` 运行 5 s）；2 分区、2 JVM × 3 线程 = 6 成员、`max.poll.records` 500、每条 `commitSync`（照一个典型 spring-kafka 服务修复前：spring-kafka 2.8、`MANUAL_IMMEDIATE`、`FixedBackOff(5 s, 3)`）；心跳 3 s、session 45 s 不缩。`LabConsumer` 仿写 2.8 提交失败处理：`--backoff=sleep`（睡、不 poll）/ `pause`（2.9 `ContainerPausingBackOffHandler`）/ `none`（提交失败不重试）。先写积压再起消费者；「同时起跑」用 `--start-at` 起跑门（门开前入组、分区暂停），「错开起跑」= m1 开始处理后再起 m2。`GroupProbe` 每秒记组状态、主人、提交位点。报告 `e2-1-report.py`，3 轮 `notes/data/e2-1-guided-rehearsal-r{1,2,3}.txt`。

**观察**（3 轮；锁定 = 有几代只有 4–5 人；用时从开始处理算）：

| 运行 | 锁定 | 不在 Stable | 超时 / 重复 | 用时 |
|---|---|---|---|---|
| a-70（一批 28 s） | 0/3 | 2–3 s | 0 / 0 | 29.5 s |
| a-80（一批 32 s） | 0/3 | 1–7 s | 2 / 2 | 35.6 s |
| b-sleep / b-pause / b-none（同时起跑，0.5 s） | 2/3 / 0/3 / 0/3 | 锁 90 s，没锁 9–14 s | 8 / 8 | 锁 124 s，没锁 134 s |
| b-sleep5 / b-pause5（同时起跑，5 s） | 3/3 / 1/3 | 76–79 s / 12 s（锁 68 s） | 8 / 8 | 124 s / 133 s |
| c-fix（`max.poll.records=50`） | 0/3 | 1–3 s | 0 / 0 | 123 s |
| s-sleep / s-pause / s-none（错开起跑） | 3/3 / 3/3 / 2/3 | 117–121 s | 7–8 / 8 | 124 s |
| s-fix（错开起跑，50 条） | 0/3 | 17–18 s | 0 / 0 | 123 s |
| d-inflow（外加 4 条/s × 180 s） | 2/3 | 锁 238–242 s，没锁 25 s | 17 / 17 | 锁 278 s，没锁 302 s |
| e-stop（STOP p0 主人 70 s） | — | 5–6 s | 0 / 0–1 | STOP 后约 45 s 被踢 |

**结论**：

- poll 超时：心跳线程 WARN `consumer poll timeout has expired` 后主动 LeaveGroup；手上那条提交 `CommitFailedException`、分区 lost、被重做，每次超时重复 1 条。`PreparingRebalance` 期间提交照样成功，**位点一直前进**（每轮每分区约 73 条），推翻设计稿「位点不前进」。
- 击鼓传花：被踢的主人没赶上报到 → 一代 4 人完成、分区给闲着的成员；它晚到的报到挑起下一次 rebalance，新主人正忙，组卡一整个 interval，新主人超时时其余人早已在 JoinGroup 等着 → 又不等它。自我维持，组 70–95% 时间不在 Stable，直到一批 < interval。
- 进入条件：错开起跑（9 次锁 8 次，s-none 那次是主人 20 ms 内赶回）；睡 5 s 退避（3/3）；短退避是几十毫秒的赛跑。锁住后 sleep / pause / none 都没解开过；只有一批 < interval（c-fix、s-fix 6/6）不超时。**换 handler 不是解药**，推翻设计稿「pause 就不风暴」。
- 锁定不拖慢吞吐（124 vs 134 s；没锁的每轮多等约 3 s 重新报到，来自心跳没缩放，生产 300 s interval 下约 1%）。风暴持续时间由积压决定：d-inflow 每轮净减约 13 条/分区。
- 三种离组：poll 超时（客户端，30 s，有 WARN）；心跳停（broker，45 s，解冻后 `UNKNOWN_MEMBER_ID from HEARTBEAT response`）；rebalance 超时（broker 在入组阶段结束时移出没来报到的忙成员，客户端**没有 WARN**，下次提交见 `UNKNOWN_MEMBER_ID from OFFSET_COMMIT response`，b-pause5 r2 8 次 lost 中 2 次）。e-stop 解冻后 range 按成员 id 把 p0 分回原主人。
- 实验坑：broker `group.initial.rebalance.delay.ms=0` 时先入组的 JVM 单独成 gen 1 并开工，「同时起跑」必须加起跑门。
- 未测：心跳缩放（pause/none 同时起跑不锁、「锁定更快」只在本实验成立，原场景每条 4 s > 心跳 3 s）；4 成员 6 分区；spring-kafka 本体（`storm-replica` 未建）；3.6.2；KIP-848；「36 条死循环 3 h」仍未解释。

## E2.4 分配器和静态成员：滚动发布

**假设**（11-23 讲义预测）：range（eager）每次 rebalance 所有人先交出全部分区；cooperative 只停要搬的分区；静态成员在 session 内重启不 rebalance；积压时 range 最久、cooperative 介于中间；批量提交时下一批超 interval 会整组不前进，静态成员救不了。

**操作**：`experiments/guided/e2-4-rolling-restart.sh`（11 个 4.2.1 运行 + 3 个 3.6.2 运行 × 3 轮，`e2-4-rehearse.sh`），时间 ÷ 10：每条 100 ms、`max.poll.records` 200、`max.poll.interval.ms` 60 s、`session.timeout.ms` 12 s、心跳 300 ms（这次心跳和 session 也缩）；2 JVM（a、b）× 2 成员、6 分区（2 台 × concurrency 2）；滚动重启：SIGTERM 优雅停 → 停 3 s（s-long 20 s）→ 重起，先 a 后 b。平稳 15 条/s；积压每分区先写 2000 条。overrun 两个运行每条 350 ms（一批 70 s > 60 s）、`--commit=batch --backoff=none`（照批量监听 + `MANUAL_IMMEDIATE` + 提交失败不重试）。报告 `e2-4-report.py`，3 轮 `notes/data/e2-4-guided-rehearsal-r{1,2,3}.txt`；积压运行的停顿以 `e2-4-guided-group-idle.txt` 为准（按组、含窗口末尾；旧报告的单分区间隔在积压时被 20 s 轮换撑大）。7 个运行因环境问题重跑（脚本 bug 已修：`all-362` 被 `*-362` 吞掉；`bin/lab` 每次调用重编导致 ClassFormatError；残留 inflow producer 把删掉的 topic 按 3 分区重建）。

**观察**（3 轮范围；「重启那台停」平稳运行 = 单分区最大端到端延迟，积压运行 = 那组分区一条都没处理的最长时间）：

| 运行 | rebalance | 重启那台停 | 另一台 | 重复 | 备注 |
|---|---|---|---|---|---|
| d-range | 4 | 0.5–3.0 s | 每次交出全部分区，p4 搬到 b-2 再搬回 | 0 | |
| d-coop | 7 | 0.8–3.4 s | 自己的分区从不交出 | 1–3 | 初始 2/2/1/1 但不连续 |
| s-range | **0** | 5.4–8.7 s | 不停 | 0 | 一直 4 人，generation 不变 |
| d-range-busy | 3–4 | 5–6 s（6 次里 1 次 26.6 s） | 不停 | 0 | 不 Stable 31–71 s |
| d-coop-busy | 4–6 | **48–64 s**（r1 重启 a 6.6 s） | 不停 | 0 | 回来时两轮 rebalance 各等约 21 s；r2 重启 a 无效（b 初始被分到 `[]`） |
| s-range-busy | **0** | 3.7–6.1 s | 不停 | 0 | |
| s-long（停 20 s > session） | 4 | 18–20 s | 6–9 s | 0 | |
| s-newid（换名字） | 1 | 16–17 s | 6–7 s | 0 | 组里最多 6 人，卡到旧名字过期 |
| s-clash（同名第三个 JVM） | 0 | 几乎不停 | 不停 | 0–1 | 旧 a 约 3 s 后 `fenced` |
| d-overrun | 2–3 | 提交位点不动 | 组变 Empty 1–2 次 | 540–908 | 不 Stable 59–110 s，WARN 12–16 |
| s-overrun | **0** | 提交位点不动 | 组一直 Stable | 1229–1239 | WARN 8，本地 lost 后同代拿回 |
| 3.6.2 | s-range-362 0 次、3.9–8.4 s；s-long-362 4 次、19–20 s、另一台 5–8 s；s-overrun-362 0 次、位点不动、重复 1232–1250 | | | | |

**结论**：

- range 按名字排序切块：a-1 p0p1、a-2 p2p3、b-1 p4、b-2 p5；**重启 a 停 4 个分区、重启 b 停 2 个**。
- 静态成员在 session 内重启：0 次 rebalance、generation 不变、另一台完全不受影响，重启那台停「停机 + 优雅停 + 启动报到」约 4–9 s（停机 3 s）；不受批大小影响。
- range 平稳时每次 rebalance 都打断没重启的那台（交出全部分区、换分区），但平稳时停顿 < 1 s（偶尔 2–3 s）；积压时没重启的那台按组看不停（做完手上那批才去报到，期间照常处理）。
- cooperative 不打断没搬的分区，但被搬的分区回来时要两轮 rebalance，**积压时每轮都要等别的成员做完一批**，停 48–64 s，比 range（5–6 s）久得多。推翻预测「range 最久」。
- 静态成员的两个退路：停机超过 session → 退回两次 eager rebalance，重启那台多白等一个 session；重起后换名字 → 新名字一报到就 rebalance，卡到旧名字 session 过期，两台都停。撞名 → 新的顶替旧的、旧的 `FencedInstanceIdException`，不 rebalance。
- 批量提交 + 一批超 interval：**提交位点一次都不前进**，整批反复重做（每轮重复约 200 条/成员）。动态成员全部超时离组、组变 Empty；静态成员不离组，组一直 Stable、0 次 rebalance，**只看组状态发现不了**。3.6.2 一样。
- 实验坑：broker 删 topic 后，没被杀掉的 producer 会立刻按默认分区数（本机 3）自动重建；`lab` 函数后台起的 `$!` 是子 shell，杀不掉 java。
- 未测：spring-kafka 本体（批量 ack 提交失败路径只读了 2.9.13 源码）；实际部署中 range 按名字排序是否让一台平时就拿 4/6 分区（推论）；KIP-848。

---

## E2.5 位点锯齿：只按节拍提交时的 LAG

**假设**（11-25 讲义预测）：只按节拍提交时工具 LAG 是锯齿，波峰 ≈ 速率 × 间隔，真实滞后（末尾 − position）接近 0；扩分区、扩成员（统一节拍）不改波峰；节拍前 `kill -9` 重放约一个间隔的数据，重启后 LAG 最高 2.5–3 万、杀后 9–11 s 恢复消费；自动提交峰值略高于 5000。

**操作**：`experiments/guided/e2-5-commit-sawtooth.sh`（7 个运行 × 3 轮，`e2-5-rehearse.sh`），时间 ÷ 10：提交间隔 18 s（对应 checkpoint 间隔 180 s 的 Flink 作业），速率不缩 1000 条/s、每条约 1 KB、key 为空；消费者 `--process-ms=0`（跟得上），`--commit=batch | auto | tick:18000`（墙钟节拍，所有成员同一时刻 `commitSync` 全部 position，照 Flink 全局 checkpoint），`--quiet --pos-ms=200` 记 position；`GroupProbe --interval=500 --csv` 记已提交位点和日志末尾。热身 20 s、记 90 s。C 组 `session.timeout.ms` 6000、心跳 2 s，`kill -9` JVM、6 s 后起新的。报告 `e2-5-report.py`（连续下降算一次提交；探针看到的提交间隔；重放 = c1 最后 position − c2 起始 position），3 轮 `notes/data/e2-5-guided-rehearsal-r{1,2,3}.txt`。有效性：真实滞后全程 < 1000（21 个运行全部有效，最大 906）。

**观察**（3 轮范围）：

| 运行 | 工具 LAG 波峰 | 谷底 | 单分区最大 | 提交间隔 | 备注 |
|---|---|---|---|---|---|
| a-batch（每批） | 无锯齿，最大 57–699 | 0 | 29–156 | 每样本 | |
| a-auto（自动 5 s） | 4,492–4,971 | 11–25 | 1,014–1,073 | 5.00–5.01 s | 低于 5000 是 500 ms 采样 |
| a-tick（节拍 18 s） | 17,532–18,023 | 19–41 | 3,333–3,396 | 17.98–18.01 s | |
| b-12p（12 分区） | 17,564–17,967 | 58–80 | **1,833–1,967** | 17.98–18.01 s | |
| b-4m（2 JVM × 2 成员） | 17,500–18,003 | 107–146 | 3,297–3,398 | 18 s | 4 成员提交差 0–94 ms，探针偶尔采在中途 |
| c-tick（节拍前 1 s kill -9） | 杀后最高 35,594–36,037 | | | | 重放 16,939–17,010；6.6–6.9 s 拿回分区；7.2–8.4 s 追平；已提交位点杀前 16.8 s 到杀后 18.9–19.3 s 不动 |
| c-auto（自动提交后 0.3 s kill -9） | 杀后最高 11,886–12,425 | | | | 重放 332–477；6.7–6.8 s 拿回分区；7.1–7.3 s 追平；位点杀后 11.8–12.2 s 才动 |

**结论**：

- 工具 LAG = 日志末尾 − 已提交位点；只按节拍提交时是锯齿，**波峰 = 总速率 × 提交间隔**，真实滞后全程接近 0。
- **扩分区、扩成员（统一节拍）不改波峰**，只把单分区变小。成员各自计时会让总和变平（没跑），但 Flink 全局 checkpoint 不是这样。
- 重放 = 速率 × 距上次提交（c-tick 约 1.7 万，c-auto 约 400），新进程从已提交位点开始（position 和 = 探针已提交和）。
- **重启后 LAG 冲到约 2 倍波峰**：新进程等它的下一个节拍才提交，已提交位点约 36 s 不动；真实滞后 7–8 s 就追平。推翻预测「2.5–3 万」。
- 杀后 6.6–7.1 s 就拿回分区（组已 Empty，本机 `group.initial.rebalance.delay.ms=0`），推翻预测「9–11 s」。
- 未测：Flink 本体（`assign()`、提交屏障快照，谷底比实验高）；failover 后约 2 倍波峰是推论；告警口径没在生产数据回放；自动提交重放的范围（三轮杀的相位一样）；成员各自计时、优雅停的对照。

## E2.6 迟到提交被拒，盲目重提把书签拉回去

**假设**（11-29 讲义预测）：迟到提交 classic、848 都被拒；抓住 `CommitFailedException`、重新入组后再提一次，classic 会被接受（broker 只查 generation），848 会被拒（以为会查分区归属）。

**操作**：`experiments/guided/e2-6-commit-fence.sh`（f-classic、r-classic、f-848、r-848 × 3 轮），1 分区、先写 600 条后空闲。A（z-1）每条 200 ms、`max.poll.records` 200（一批 40 s）、`max.poll.interval.ms` 15 s、`--commit=batch`；A 开始后起 B（每条 5 ms、每批 50 条、批量提交），B 接手后约 3.5 s 做完提交 600 并闲着。f-* 被拒就丢；r-* `--recommit=blind`（`poll()` 后再提，直到成功，不查归属）。重提成功（f-* 失败后 0.5 s）再 3 s `kill -9` B，看 A 接手起点。classic session 6 s / 心跳 2 s；848 用 broker 默认 45 s / 5 s。报告 `e2-6-report.py`（探针 200 ms 看已提交位点倒退；重放 = B 最后处理 + 1 − A 起点）。

**观察**（3 轮完全一致）：

| 运行 | 迟到提交 | 重提 | 已提交位点 | A 接手起点 | 杀 B 到接手 |
|---|---|---|---|---|---|
| f-classic | 拒：客户端「not part of an active group」 | – | 600 不动 | 600，重放 0 | 约 5 s |
| r-classic | 拒 | 第 5 次 / 约 510 ms 成功（前 4 次 `RebalanceInProgressException`），gen 3，own `[]` | 42.2–42.4 s **600 → 200**，之后不动 | 200，重放 400（算的） | 约 5 s |
| f-848 | 拒：broker `UNKNOWN_MEMBER_ID` | – | 600 不动 | 600，重放 0 | 41–47 s |
| r-848 | 拒 | 第 1 次 / 约 110 ms 成功，member epoch 5，own `[]` | 42.0–42.3 s **600 → 200**，之后不动 | 200，重放 400（算的） | 41–47 s |

**结论**：

- 迟到提交两种协议都拒。classic 在客户端拒、不发请求；848 由 broker 回 `UNKNOWN_MEMBER_ID`。
- **盲目重提两种协议都收**：broker 只查成员身份和 generation / member epoch，不查分区归属。推翻预测「848 会拒」。
- 书签被拉回 200 后，只要接手的成员不再提交（这里 B 已做完、闲着），就一直停在 200，下一次换主人重做 200–599。实验接手后 3 s 就结束，只看到 16 条重复，400 是按起点算的。
- 848 下 A 的 poll 超时晚到：interval 15 s，6 次里 5 次在上次 `poll()` 后约 20.5 s 才离组（1 次 15.7 s）；classic 准时 15 s。原因没查。
- 未测：spring-kafka 本体（它不会这样重提）；带归属检查的重提。

---

## E2.7 KIP-848：基础、风暴、滚动重启

**假设**（11-29 讲义预测）：classic 的 session / 心跳 / 分配器配置在 848 下「被忽略」，可以按组把 session 调到 12 s，broker 对 classic 打弃用日志；风暴下不锁且比 classic 快；滚动重启只停重启那台的分区，积压时等一批、一轮就好。

**操作**：

- 基础 `experiments/guided/e2-7-basics.sh`（× 3 轮）：三个 classic 配置；`kafka-configs.sh --entity-type groups` 改 session / 心跳；6 分区，classic（range）组和 848 组各 2 成员，`--describe --members --verbose` 对比，第 35 s 各加第 3 个成员；客户端日志按类型计数；broker 日志 grep classic。
- 风暴 `e2-1-poll-storm.sh all-848`（k-s-sleep、k-s-none、k-b-sleep5 × 3 轮）：实验 8 的条件（2 分区、2 JVM × 3、积压 600、每条 400 ms、`max.poll.records` 500、interval 30 s、每条提交）。对照实验 8 的 classic 数据（心跳 3 s、session 45 s 没缩，与 848 默认接近）。
- 滚动 `e2-4-rolling-restart.sh all-e11`（× 3 轮）：实验 9 的条件（6 分区、a、b × 2 成员、15 条/s、每条 100 ms、每条提交、interval 60 s、停机 3 s），classic 也用默认 45 s / 3 s 重跑对照：d-range-def、d-coop-def、d-848；busy（先积压 12000，每批 200 条 = 20 s）：d-range-busy-def、d-coop-busy-def、d-848-busy；静态 s-848。探针「稳定」要求 N 个不同主人（848 下 Stable 也可能一人拿全部）。

**观察**（3 轮范围）：

- 基础：三个配置都 `ConfigException`（起不来）；按组 session 12 s / 心跳 1 s 被拒（`InvalidConfigurationException`，低于 `group.consumer.min.*` 45 s / 5 s），50 s 可以；broker 没有 classic 弃用日志。848 起步时第一个人拿全部 6 个分区，约 11 s 才均分；加第 3 人：classic eager range 全部交出、0.5 s 分完；848 只收回 p2、p5（入组后约 4.5 s），新人约 5 s 后拿到。

| 风暴 | 锁 | poll 超时 / 重复 / 提交失败 | 用时（从开始处理） | 实验 8 classic |
|---|---|---|---|---|
| k-s-sleep | 0/3 | 8 / 7–8 / 7–8 | 158–162 s | s-sleep 3/3 锁，124 s |
| k-s-none | 0/3 | 8 / 8 / 8 | 155–160 s | s-none 2/3 锁，124–132 s |
| k-b-sleep5 | 0/3 | 8 / 8 / 8 | 134–136 s | b-sleep5 3/3 锁，124–125 s |

| 滚动 | 重启那台的分区停 | 另一台 | 不在 Stable | FENCED | 重复 |
|---|---|---|---|---|---|
| d-range-def | 0.8–3.1 s | 0.4–0.9 s | 9–10 s | – | 0 |
| d-coop-def | 0.8–3.0 s | 0.6–3.2 s | 12–18 s | – | 0–4 |
| d-848 | 2.8–4.1 s | 0.7–1.3 s | 38 s | 0 | 0 |
| s-848 | 3.9–4.1 s | 0.3–0.9 s | 17–18 s（一直 4 人） | 0 | 0 |
| d-range-busy-def | 4.6–6.4 s | 0.2 s | 11–15 s | – | 0 |
| d-coop-busy-def | 4.7–6.4 s（1 次 21.2 s） | 0.2 s | 11–17 s | – | 0 |
| d-848-busy | 3.8–135 s | 0.2–1.1 s | 158–284 s | 2 / 7 / 1 | 2 / 10 / 1 |

**结论**：

- 848 下 session / 心跳只能 ≥ broker 下限 45 s / 5 s，客户端配了就起不来；死成员 41–47 s 才被发现（E2.6）。推翻预测「被忽略」「可调到 12 s」「打弃用日志」。
- 848 没有全组停顿，但**每次换手要等下一个心跳，还要等原主人下一次 `poll()`**。
- 风暴：0/9 锁定，但 poll 超时、重复、提交失败和实验 8 一样多，而且更慢。错开起跑时第一个心跳到的成员拿走 p0、p1，从 p1 取了 200 s 的一批，p0 要等它 poll 超时后的下一次 `poll()` 才交出，前 32–38 s 没人处理（3/3）。同时起跑只慢约 10 s。推翻预测「更快」。
- 积压滚动（d-848-busy）最糟：让出分区要两次 `poll()`（第一次才开始 reconcile、这次 `poll()` 又拿回一批；下一次才调 revoked），**进入 RECONCILING 60.0 s（= `max.poll.interval.ms`）还没到目标就 FENCED**，全部分区 lost、重新入组。新进程起来后组 66–122 s 才稳定（classic busy-def 3–6 s）。推翻预测「等一批、一轮」。
- 平稳滚动 848 重启那台停 2.8–4.1 s（classic 默认值 0.8–3.1 s），静态成员 s-848 和 classic 静态一样不变成员数。
- 未测：classic→848 在线迁移；rebalance 时限只在 interval 60 s 一个值上看；实验 9 d-coop-busy（缩小的心跳）48–64 s 与这次 busy-def 5–6 s 的差异没查；三条线并行、第 1 轮与第 2–3 轮相隔约 9 小时，跟实验 8、9 是跨条件对比。

---

## E2.8 fetch 参数：`max.poll.records` 切片，`fetch.min.bytes` × `fetch.max.wait.ms`

**假设**（11-29 讲义预测）：fetch 请求数和 `max.poll.records` 无关；低流量下 `fetch.min.bytes` 64 KB 每次等满 500 ms（平均约 250 ms），等 100 ms 时约 50 ms；高流量下 64 KB 请求数降、延迟几乎不变。

**操作**：`experiments/guided/e2-8-fetch.sh all`（8 个运行 × 3 轮，串行、不和别的实验并行），1 成员、3 分区、每条约 1 KB、不压缩、自动提交，`--metrics-ms=1000` 每秒记 `consumer-fetch-manager-metrics`（fetch-total、bytes / records-consumed-total、fetch-latency-avg、fetch-size-avg、records-per-request-avg）、`poll()` 次数、端到端延迟（处理完 − CreateTime，`--e2e-from` 去掉前 10 s 热身）。切片：先写 60000 条，`max.poll.records` 500 / 50 / 5；低流量 10 条/s × 70 s；高流量 5000 条/s × 70 s。报告 `e2-8-report.py`。

**观察**（3 轮一致）：

| 运行 | fetch 请求 | 每次 fetch | `poll()` | 端到端延迟 | fetch-latency-avg |
|---|---|---|---|---|---|
| s-500 / s-50 / s-5 | 24–25 次（总） | 约 2.3 MB | 162 / 1240 / 12038 次 | 读完约 1 s | 122–137 ms |
| l-default | 10 次/s | 1 条 | 12–13 次/s | p50 8–10 ms，p99 18 ms | 108 ms |
| l-min64k | 2 次/s | 5 条 | 10 次/s | 平均 262–264 ms，p99 516–519 ms | 503 ms |
| l-min64k-w100 | 9.6–9.8 次/s | 1 条 | 16–17 次/s | 平均 58–63 ms，p99 115–123 ms | 102 ms |
| h-default | 180–182 次/s | 27 条 | 180–182 次/s | p50 4 ms，p99 8–11 ms | 6 ms |
| h-min64k | 61 次/s | 82 条 | 61 次/s | p50 10–11 ms，p99 20–37 ms，最大 503–506 ms | 18 ms |

**结论**：

- `max.poll.records` 只决定从缓冲里切多少给 `poll()`，**不改 fetch 请求数**。调小它治 poll 超时不增加网络开销。
- `fetch.min.bytes` 只在流量大到能很快攒够时省请求：5 MB/s 下少 2/3，代价 p50 4 → 10 ms、p99 约 2–4 倍，停写后的尾巴等满 `fetch.max.wait.ms`（最大 503–506 ms 都出现在最后）。推翻预测「延迟几乎不变」。
- 低流量下 64 KB 等满 500 ms；把等待缩到 100 ms（比记录间隔还短）请求一次不省、延迟 6 倍。
- `fetch-latency-avg` 包含 broker 的等待（低流量时约等于记录间隔或 `fetch.max.wait.ms`），不是网络延迟。
- 未测：`max.partition.fetch.bytes`；跨机器网络；压缩。

---

## 实践要点

| 常见结论 | 实验室结果 | 状态 |
|---|---|---|
| spring-kafka 2.8 睡眠退避把一次离组放大成自持风暴 | 5 s 睡眠每次都锁进击鼓传花，但位点一直前进；锁住后 pause / 不重试也解不开 | ⚠️ 修正：放大的是「组一直 rebalance」，不是「不前进」 |
| 提交失败不重试就能治风暴 | 错开起跑时 none 也 2/3 锁定，锁住后解不开 | ❌ 不够 |
| 修法：`max.poll.records` 让一批 < interval | c-fix、s-fix 6/6 不超时 | ✅ 证实 |
| `max.poll.records` 200 × `max.poll.interval.ms` 600 s 够用 | 每条 < 3 s 才安全；每条 4 s（2 次同步发送 × linger 2 s）会一批 800 s | ⚠️ 按「每条最慢耗时 × max.poll.records」核算 |
| 静态成员「session 内重启不 rebalance」 | s-range 0 次 rebalance、另一台不受影响，重启那台停约 4–9 s（停机 3 s 时） | ✅ 证实；前提：重启 < `session.timeout.ms`、`group.instance.id` 不变 |
| 批量 ack，一批超 interval 时 | 提交位点一次都不前进、整批重做；静态成员下组一直 Stable，看不出来 | ⚠️ 要监控每批耗时的最大值 |
| 换 cooperative-sticky 能减少发布影响 | 平稳时没搬的分区不停；积压时被搬分区停得比 range 久得多 | ⚠️ 静态成员已不 rebalance，换分配器收益小，积压时还更糟 |
| Flink 按 checkpoint 提交的积压告警：波峰 = 速率 × checkpoint 间隔，扩并行度 / 扩分区不改幅度 | 波峰 = 速率 × 间隔，12 分区、4 成员统一节拍都不变；真实滞后接近 0 | ✅ 证实（机制）；告警宜看窗口内 LAG 的最小值 |
| Flink failover 后 LAG | 实验里重启后 LAG 冲到约 2 倍波峰，真实滞后 7–8 s 就追平 | 🔍 推论，未在 Flink 本体验证 |
| 迟到提交 `CommitFailedException`：跳过、靠重投 | 两种协议都拒；「抓住再提一次」两种协议都被接受，书签倒退到被拒的位点，下一次换主人重做 | ✅ 跳过是对的；补提必须先查 `assignment()` |
| 以后升级 KIP-848 能治风暴 / 滚动发布更平滑 | 风暴不锁但超时、重复照旧且更慢；平稳滚动和 classic 差不多；积压 + 长批时 reconcile 超 `max.poll.interval.ms` 被 FENCED，最糟 | ⚠️ 不能当治风暴的办法；升级前删掉 session / 心跳 / 分配器配置，批耗时要远小于 interval 的一半 |
| 调小 `max.poll.records` 会多发请求 | fetch 请求数不变，只多 `poll()` 调用 | ✅ 放心调小 |
| 大流量源表调 `fetch.min.bytes` 省请求 | 5 MB/s 下 64 KB 少 2/3 请求，p99 翻 2–4 倍；低流量上只加延迟 | 🔍 看流量和延迟要求再定；`fetch-latency-avg` 高不代表网络慢 |
