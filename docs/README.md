# Kafka 入门笔记

> **关于这份笔记**：这是作者学 Kafka 的完整记录，Claude 担任导师。讲义、讲评和多数参考答案由 Claude 生成；深度实验 8–11 由 Claude 跑，7–11 的预测和自测参考答案由 Claude 代写，作者负责定范围、读结论、核对生产问题。入门 8 课、深度实验 0–6 和考试里的作答是作者本人写的，分数和错题都原样保留。文中的「用户」指作者。

从零开始，一课一课学。每课 30–45 分钟。

## 怎么上课

1. 看讲义，先建直觉。
2. 动手前写下你的预测。
3. 按步骤操作，命令都可以直接复制。
4. 回答课后的 3 个问题，发给 Claude。
5. Claude 讲评，纠正理解，讲清原理。讲评写回这一课的 `notes.md`。

预测和实际不一样的地方，就是学到东西的地方。第 1 课就是这样。

## 目录

| 位置 | 放什么 |
|---|---|
| `summary.md`、`glossary.md` | 总复习、术语表，复习从这里开始 |
| `lessons/` | 入门 8 课的讲义和讲评（11-10 统一成七节结构：要点、我错过的点、结果速查、连回生产、没测的、自测题、命令与材料） |
| `exams/` | 所有考试和小测 |
| `deep/` | 深度实验的讲义和讲评（只放笔记） |
| 仓库根目录（`../`） | **所有实验代码和原始数据**，见下面的「代码在哪」 |

## 课程表

| 课 | 主题 | 目录 | 状态 |
|---|---|---|---|
| 1 | 第一条消息：topic、分区、offset | [01-first-message](lessons/01-first-message/notes.md) | ✅ 已讲评，已整理复习版 |
| 2 | 消费组：多个消费者怎么分工，读到哪了怎么记 | [02-consumer-groups](lessons/02-consumer-groups/notes.md) | ✅ 已讲评，已整理复习版 |
| 3 | key 与消息顺序 | [03-keys-and-ordering](lessons/03-keys-and-ordering/notes.md) | ✅ 已讲评，已整理复习版 |
| 4 | 消息存在哪、存多久 | [04-storage-and-retention](lessons/04-storage-and-retention/notes.md) | ✅ 已讲评，重做完成，已整理复习版 |
| 5 | 用 Java 写最小的生产者和消费者 | [05-java-producer-consumer](lessons/05-java-producer-consumer/notes.md) | ✅ 已完成，已整理复习版 |
| 6 | 生产者怎么攒批：linger、batch、压缩 | [06-batching](lessons/06-batching/notes.md) | ✅ 已讲评（复习版） |
| 7 | 副本：3 台 broker 挂一台会怎样（3 节点集群） | [07-replication](lessons/07-replication/notes.md) | ✅ 已讲评（复习版） |
| 8 | 出错时会怎样：回到真实的生产问题 | [08-when-things-go-wrong](lessons/08-when-things-go-wrong/notes.md) | ✅ 已讲评（复习版） |

**总复习**：[summary.md](summary.md) 把第 1–8 课串成一条线，含跨课速查（从哪开始读、会丢 / 会重的场景、监控盲区、关键配置）、全部易错点和测试后还没稳的点。

**摸底考**：[final-exam.md](exams/final-exam.md)（11-03，73 / 100），含逐题讲评和要补的 6 点。错题小测：[final-exam-retest.md](exams/final-exam-retest.md)（77 / 100）。短测：[final-exam-retest2.md](exams/final-exam-retest2.md)（72 / 100）。

**书签实验**：[00-bookmark-reset](deep/00-bookmark-reset/notes.md)（11-04 完成），验证了「有书签时改 `earliest` 没用，`--reset-offsets` 才有用」。

**深度实验**：[1. 生产者的内存为什么会卡住](deep/01-bufferpool/notes.md)（已完成）；[2. 箱子超过 broker 上限会怎样](deep/02-batch-too-large/notes.md)（已完成）；[3. 不带 key 时，生产者在一个分区上停多久](deep/03-sticky-partitioner/notes.md)（11-09 完成）；[4. 一条消息比箱子还大，会怎样](deep/04-large-records/notes.md)（11-09 完成，自测已讲评）；[5. 压缩是整箱压，不是一条一条压](deep/05-compression/notes.md)（11-10 完成，6 道自测题已讲评）；[6. 重发会造成重复和乱序，幂等都挡得住](deep/06-idempotence/notes.md)（11-19 完成，6 道自测题已讲评）；[7. acks 的代价，和一个慢副本拖慢了谁](deep/07-acks/notes.md)（11-20 完成；预测、讲评、自测由 Claude 代答）；[8. poll 超时和 rebalance 风暴](deep/08-poll-storm/notes.md)（11-21 完成；同样由 Claude 代答）；[9. 分配器和静态成员：滚动发布时谁停、停多久](deep/09-assignor-static/notes.md)（11-24 完成；同样由 Claude 代答）；[10. 位点锯齿：积压告警为什么没积压也天天报](deep/10-commit-sawtooth/notes.md)（11-25 完成；同样由 Claude 代答；11-29 追问 6 个已写进文末「附：追问」，笔记已精简，「上次提交 16.8 s 前」更正为约 17.05 s）；[11. 提交被拒、新版 rebalance 协议、fetch 参数](deep/11-commit-848-fetch/notes.md)（11-29 完成；同样由 Claude 代答；最重要的发现：848 下积压 + 长批时成员会被 FENCED，比 classic 更糟）。

**深度实验复习卡**：[deep/review.md](deep/review.md)，实验 0–11 的结论、64 MB 的四个后果、我错过的点、生产核对清单和 56 道自测题，复习深度实验先看这一份。11-10 起实验 0–5（11-19 加实验 6，11-20 加实验 7，11-21 加实验 8，11-24 加实验 9，11-25 加实验 10，11-29 加实验 11）的讲义和复习卡统一成同一结构（要点、我错过的点、结果速查、连回生产、没测的、自测题与讲评、材料在哪）。

新词都收在 [glossary.md](glossary.md)，复习时先扫一遍。

## 代码在哪（仓库根目录）

| 位置 | 放什么 |
|---|---|
| `learn/` + `bin/learn` | 入门课的 Java 小程序 |
| `src/main/java/lab/` + `bin/lab` | 深度实验的生产者程序和指标工具 |
| `experiments/e*.sh` | 深度实验的完整脚本，一次跑完 |
| `experiments/guided/` | 带着做的版本，一次跑一步，对应 `deep/` 的讲义 |
| `notes/stage-*.md` | 实验结论，做完再对照 |
| `notes/data/` | 笔记引用的原始输出，你的 BufferPool 三次运行是 `e1-2-guided-*.log` |
| `runs/` | 带着做的脚本和长时间预演的逐成员日志，不进版本库（`mvn clean` 不会清掉） |

## 环境

1. 用 [bootcamp-framework](https://github.com/thezhuling/bootcamp-framework) 起 broker：`cd bootcamp-framework/doc/docker/kafka && docker compose up -d --wait`。
2. 进入仓库根目录：

```shell
# 在仓库根目录
bin/k kafka-topics --list
```

- `bin/k` 在 Kafka 容器里运行官方命令行工具。它会自动补上连接哪台 broker，并先打印完整命令。
- 网页控制台 kafka-ui：http://127.0.0.1:8895
- 第 7 课要临时换成 3 节点集群，步骤在那一课的第 0 步和最后一步。

## 入门之后

8 课走完后，再看更深的实验记录，那时可以当参考答案对照：

- [`notes/stage-0.md`](../notes/stage-0.md)：段文件、压缩、位点的底层细节
- [`notes/stage-1.md`](../notes/stage-1.md)：生产者内部机制，以及对生产的启示
- [`notes/stage-2.md`](../notes/stage-2.md)：消费者与组（poll 超时、rebalance 风暴、心跳停）
