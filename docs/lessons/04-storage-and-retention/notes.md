# 第 4 课：消息存在哪、存多久

**状态**：10-12 开课，10-13 重做两次（判断题、理解检查 2 轮、追问 4 个）。

**一句话**：消息按段存在 broker 磁盘上，到期整段删除，和有没有人读过无关。书签只是一个数字；它指着的消息被删了就叫越界，消费者回来时按 `auto.offset.reset` 跳走。

## 1. 五条要点

**① 消息和书签是两套东西，互不相干**

| | 消息本身 | 书签 |
|---|---|---|
| 存在哪 | broker 磁盘：分区目录 → 段文件 → batch → 消息 | 内部 topic `__consumer_offsets` |
| 是什么 | 一条条消息，offset 只增不减 | (组, topic, 分区) → 一个数字：下一条读几号 |
| 什么时候变 | 段里最新一条过期 → **整段删** | 读了提交 → 前进；**越界 → 被挪走** |
| 互相影响 | 删消息**不改**书签 | 读消息、提交书签**不删**消息 |

比喻：**分区是一本会自动撕页的本子**（页码 = offset，撕掉不重新编号；管理员按时间整沓撕，不看有没有人读过）；**书签是前台登记簿上的一个页码**。读者回来时拿页码去翻：页还在就接着读，页被撕了就按 `auto.offset.reset` 处理。

**② 磁盘结构：分区 → 段 → batch → 消息**

```
/var/lib/kafka/data/orders-1/                 ← 一个分区 = 一个目录 <topic>-<分区号>
└─ 00000000000000000000.log（205 字节）        ← 一个段，文件名 = 段里第一条的 offset，补零到 20 位
   ├─ batch 1（position 0，122 字节）：offset 0–2，生产者 3012
   └─ batch 2（position 122，83 字节）：offset 3，生产者 3013
```

- **batch** 是生产者一次打包发出的一组消息。压缩、校验、传输都以 batch 为单位。
- 按 offset 找消息：先找「文件名 ≤ 目标 offset 的最大那个段」。新消息总写在最后一个段。
- 目录里的文件：

| 文件 | 作用 |
|---|---|
| **`.log`** | **消息本身** |
| `.index` / `.timeindex` | 索引：offset → 字节位置；时间 → offset（如「从昨天 8 点重放」）。预占 10 MB，滚动时截短 |
| `.snapshot` | 生产者状态快照（producerId → 写到第几号），防重试重复（幂等）；broker 重启时先加载它，不用从头扫分区。文件名是拍快照时的末尾 offset，段滚动或 broker 正常关闭时写 |
| `leader-epoch-checkpoint` | 每一任 leader 从哪个 offset 开始写。第 7 课：副本回来后靠它截掉和新 leader 不一致的部分 |
| `partition.metadata` | 这个目录属于哪个 topic（topic_id），删了重建的同名 topic 不会和旧残留混淆 |

**③ 滚动和删除：整段、只看时间**

| 配置 | 默认值 | 含义 |
|---|---|---|
| `retention.ms` | 7 天 | 段里**最新**一条超过它，整段删除 |
| `retention.bytes` | -1 | 不按大小删 |
| `segment.bytes` | 1 GB | 段写满就滚动 |
| `segment.ms` | 7 天 | 段最多写 7 天就滚动，哪怕没写满 |

- **按整段删，不按条删**。删除时刻 ≈ 段里最后一条的时间 + `retention.ms` + 最多一个检查间隔（默认 5 分钟，本地 30 秒）。
- **先改名 `.deleted`，约 60 秒后真删**。正在写的段全部过期时，先开一个以末尾 offset 命名的空段，再删旧段。
- **offset 不重新编号**。删掉 0–5 后，最早 offset 变成 6。
- **小流量 topic 一条消息最长活约 14 天**：段要写满 7 天才滚动，滚动时最新一条是第 7 天写的，再等它过 7 天。
- **batch 里没有「有效期」字段**，只有写入时间 `CreateTime`。过期是 broker 算出来的，所以改 `retention.ms` 对旧消息立刻生效。
- 删不删和读没读无关：组 A 读完、组 B 3 天没读，同一时刻删。

**④ 书签越界：被挪走，LAG 看不出来**

书签三条规则：有效 → 接着读；没有 → 看 `auto.offset.reset`；**越界（小于现存最早 offset）→ 当作没有，也看 `auto.offset.reset`**。

```
offset   100 ………… 299 │ 300 ………… 499 │ 500
         已经删了        │ 还在磁盘上      │ 末尾：下一条新消息写这里
         ↑ 书签 100        ↑ earliest       ↑ latest
```

- `latest`：从 **500** 开始，还在磁盘上的 300–499 也被跳过。
- `earliest`：从 **300** 开始，永远丢的只有 **100–299**。
- **书签前进有两种方式**：读了消息后提交，或者越界后被挪走。后一种看上去和「读完了」一模一样。
- **LAG = 末尾 − 书签，只是减法**，会把已删的消息也算进去。越界前显示书签 100、LAG 400，看不出 200 条已经没了。

**⑤ 跳过 ≠ 删除**

| | 第 3 课：扩分区后新分区被跳过 | 第 4 课：书签越界 |
|---|---|---|
| 消息还在吗 | 在，只是书签越过了 | 不在了，已从磁盘删除 |
| 能补救吗 | **能**，`--reset-offsets --to-earliest` | **不能**。重置只改书签 |
| 配 `earliest` 有用吗 | 有，一条不漏 | 只能救回还没删的那部分 |

## 2. 我错过的点

| 题 | 我答的 | 应该是 |
|---|---|---|
| 分区目录里有哪些文件 | 列了 `.index`、`.timeindex` 等，漏了 `.log` | 消息本身在 `.log` 里 |
| `baseOffset` 那行代表什么 | 记录消息有效期、储存点位 | 是 batch 头。「储存点位」对（`position`）；没有有效期字段 |
| 越界后的书签和 LAG | 看到 9 / 0，以为读完了 | 那是重启后的值。重启前是书签 3、LAG 6；9 是被挪过去的 |
| 越界后 `latest` 从哪开始 | 300（现存最早） | 500（末尾） |
| 哪段永远丢了 | 100–300 | 100–299，300 还在 |
| 第 3 课跳过的消息能找回吗 | 找不回 | 能，消息还在 |
| 怎么防越界丢数 | 保留期设得很短 | 方向反了：保留期要**比最长停机更长** |

做操作也出过一次错：第一次实践多发了一次，写了 9 条。

## 3. 结果速查

条件：topic `short-lived`，1 个分区，`retention.ms` = 60000（1 分钟）。组 `g-slow` 读完 m1–m3 后停掉，再写 m4–m6 没人读，等 2 分钟后重启（不带 `--from-beginning`），再写 m7。

| 检查点 | 最早 offset | 最新 offset | 目录里的 `.log` | 书签 | LAG | 从头读到 |
|---|---|---|---|---|---|---|
| ① 读完 m1–m3、A 停掉后 | — | 3 | — | 3 | 0 | — |
| ② m4–m6 刚写入 | 0 | 6 | `…00.log` | 3 | 3 | 6 条 |
| ③ 等满 2 分钟 | 6 | 6 | `…06.log`（可能还有 `…00.log.deleted`） | 3 | 3 | **0 条** |
| ④ 重启后、m7 前 | — | 6 | — | **6** | 0 | — |
| ⑤ 收到 m7 后 | — | 7 | — | 7 | 0 | — |

- ② → ③：书签和 LAG 一个数都没变，读到的条数从 6 变成 0。
- ③ → ④：一条没读，书签从 3 跳到 6。
- m6 写入约 85 秒后整段删除。10-13 两次实测时间线一致。

## 4. 连回生产

- **保留期 = 消费者最长能停机多久**。消费服务挂掉或积压超过保留期，没读的消息被静默删掉。监控上看到：LAG 一直很大，重启后突然归 0，没有报错。
- 怎么防：
  - 保留期**比最长可能的停机时间更长**。
  - 按「最旧的未读消息有多久」告警，比如积压时间超过保留期的一半就报警。
  - 组长时间没有活跃成员、书签长时间不动，也告警。
  - 消费者配 `earliest`，万一越界至少能读回还没删的。
- 和 RocketMQ 对照：RocketMQ 所有 topic 写一串 CommitLog，`fileReservedTime` 默认 72 小时（本地配 48），凌晨 4 点删；Kafka 每个分区各管各的段，按 topic 配保留期，每个检查周期都删。

## 5. 这次没测、别当结论的

- `.index` / `.timeindex` 怎么用于查找：只看了文件，没测按时间重放。
- 14 天最长存活：推算，没等 14 天实测。
- `leader-epoch-checkpoint` 的截断作用：这课单节点用不上，第 7 课才涉及。

## 6. 自测题（先答再展开）

⚠️ = 我当时答错或只答对一半的题。

**判断题**

<details>
<summary>A. 消费组读过的消息，Kafka 会更早删掉</summary>

错。删不删只看时间。
</details>

<details>
<summary>B. LAG 是 3，就说明还有 3 条消息等着读</summary>

错。LAG 只是减法，那 3 条可能已被删（检查点 ③）。
</details>

<details>
<summary>C. 书签只会因为「读了消息」才往前走</summary>

错。越界时会被直接挪走（检查点 ④：3 → 6）。
</details>

**存储**

<details>
<summary>1. 段文件 00000000000000001024.log 里，第一条消息的 offset 是多少？</summary>

1024。段的文件名就是这一段第一条消息的 offset。
</details>

<details>
<summary>2. 目录里有 …0000.log、…5000.log、…9000.log。(a) offset 6000 在哪个文件？(b) 新消息正在写哪个？</summary>

(a) `…5000.log`，6000 落在 5000–8999。(b) `…9000.log`，新消息总是写最后一个段。
</details>

<details>
<summary>3. dump 输出里，batch 1 是 position: 0 size: 122，batch 2 是 position: 122 size: 83。这个 .log 文件有多大？</summary>

205 字节。batch 是首尾相接存放的：122 + 83 = 205。
</details>

<details>
<summary>4. ⚠️ batch 头里有没有记录消息的有效期？改了 retention.ms，对已经写入的消息生效吗？</summary>

没有。batch 只记写入时间 `CreateTime`，过期时间由 broker 用「段里最新一条的时间 + `retention.ms`」算出来，所以改了立刻对旧消息生效。
</details>

<details>
<summary>5. 分区目录里的 .snapshot 文件是干什么用的？</summary>

生产者状态快照：记录每个生产者往这个分区写到了第几号。broker 靠它识别重试发来的重复消息（幂等）；broker 重启时先加载它，就不用从头扫整个分区。
</details>

**删除**

<details>
<summary>6. 保留 1 小时。段甲存 10:00–10:50 的消息，段乙从 10:50 开始写、还在写。11:10 时 10:00 那条还能读到吗？段甲大约什么时候删？</summary>

能读到。看段里最新一条：10:50 + 1 小时 = 11:50，再加最多一个检查间隔。
</details>

<details>
<summary>7. 流量很小的 topic，用默认配置，一条消息最长能活多久？</summary>

约 14 天。段要写满 7 天（`segment.ms`）才滚动，滚动时段里最新的一条是第 7 天写的；等它也过 7 天，整段才被删。
</details>

**书签与越界**

<details>
<summary>8. 某消费组的 LAG 显示 500 万，这 500 万条一定都还能读到吗？</summary>

不一定。LAG 只是「末尾 offset − 书签」，不知道中间有没有消息已经被删。积压时间超过保留期，前面一部分已经没了。
</details>

<details>
<summary>9. ⚠️ 书签 100、末尾 500、LAG 400，现存最早 300。(a) 实际还能读到几条？(b) latest 重启从哪开始？(c) earliest 从哪开始？哪段永远丢了？</summary>

(a) 200 条（300–499）。(b) **500**（末尾），不是 300。(c) 300；永远丢的是 **100–299**，300 还在。
</details>

<details>
<summary>10. 最早 300、末尾 500，新建组 g-new。latest 和 earliest 各从哪开始？启动后又写进 1 条新消息，两种配置下它分别是第几条被读到的？</summary>

`latest` 从 500，新消息是第 1 条被读到的；`earliest` 从 300，新消息是第 201 条，要先读完 300–499。
</details>

<details>
<summary>11. ⚠️ --reset-offsets --to-earliest 能找回第 4 课里删掉的 100–299 吗？第 3 课扩分区跳过的消息呢？为什么不一样？</summary>

第 4 课找不回：消息已经从磁盘删了，重置只改书签。第 3 课**能找回**：消息还在，只是书签越过了它们。
</details>

<details>
<summary>12. 一个 topic 保留 1 天，消费服务挂了 2 天才恢复，书签停在挂掉的那一刻。配 latest 和配 earliest，恢复后分别会怎样？</summary>

书签越界，两种配置都走 `auto.offset.reset`。`latest`：直接跳到末尾，2 天的数据一条都没读到（1 天已删，另 1 天还在也被跳过）。`earliest`：从现存最早的一条开始读，已删的 1 天丢了，还在的 1 天能补上。
</details>

<details>
<summary>13. ⚠️ 服务挂了 8 天，保留期默认，重启后 LAG 一下子掉到 0、没有报错。(a) 发生了什么？(b) 怎么防？</summary>

(a) 书签越界，按 `latest` 被挪到末尾，LAG 归 0；超过 7 天的消息已删，剩下的也被跳过。(b) 保留期**设得比最长停机更长**（不是更短）；按积压时间告警；组无活跃成员/书签不动告警；消费者配 `earliest`。
</details>

## 7. 命令与材料

| 想看什么 | 命令 |
|---|---|
| topic 的保留/滚动配置 | `bin/k kafka-configs --describe --topic <t> --all \| grep -E '^ +(retention\|segment)\.(ms\|bytes)='` |
| broker 上有哪些分区目录 | `docker exec bootcamp-kafka ls /var/lib/kafka/data` |
| 一个分区目录里的文件 | `docker exec bootcamp-kafka ls -l /var/lib/kafka/data/<t>-<分区>` |
| 段文件里的 batch 和消息 | `bin/k kafka-dump-log --files <.log 路径> --print-data-log` |
| 现存最早 / 末尾 offset | `bin/k kafka-get-offsets --topic <t> --time earliest`（或 `latest`） |
| 组的书签和 LAG | `bin/k kafka-consumer-groups --describe --group <g>` |
| 不带组从头读一遍（看消息还在不在） | `bin/k kafka-console-consumer --topic <t> --from-beginning --timeout-ms 5000` |
| 把书签拨回最早（先停组内消费者） | `bin/k kafka-consumer-groups --reset-offsets --group <g> --topic <t> --to-earliest --execute` |

**读 `kafka-dump-log` 的输出**：不以 `|` 开头的长行是 batch 头，以 `|` 开头的是消息。入门只看 6 组：`baseOffset`/`count`（从哪个 offset 起、几条）、`position`/`size`（在文件里第几字节起、占多少）、`CreateTime`（batch 里最新一条的时间，判断过期用它）、`producerId`/`sequence`（幂等用）、`compresscodec`（压缩方式），消息行的 `key`/`payload`。对账：各 batch 的 size 相加 = `.log` 文件大小。

