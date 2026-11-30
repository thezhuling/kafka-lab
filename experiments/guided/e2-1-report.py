"""Summary of one e2-1-poll-storm.sh run: group timeline from the probe, and from the member logs
how many records were handled twice, poll timeouts, commit errors and generations."""
import collections
import glob
import re
import sys

out, label = sys.argv[1], sys.argv[2]
gen1_check = "--gen1-check" in sys.argv[3:]
members = sorted(f for f in glob.glob(f"{out}/{label}-*.log")
                 if not re.search(r"-(probe|producer|inflow|stop)\.log$", f))

t0ms = None
for line in open(f"{out}/{label}-producer.log"):
    if m := re.match(r"BURST t0=(\d+)", line):
        t0ms = int(m.group(1))
if t0ms is None:
    # e-stop writes no BURST line: recover t0 from any member line "HH:mm:ss.SSS t=  12.3 ..."
    import datetime
    for f in members:
        for line in open(f):
            if m := re.match(r"(\d\d):(\d\d):(\d\d)\.(\d{3}) t= *([\d.]+) ", line):
                h, mi, s, ms, rt = m.groups()
                day = datetime.datetime.now().replace(hour=int(h), minute=int(mi), second=int(s),
                                                      microsecond=int(ms) * 1000)
                t0ms = int(day.timestamp() * 1000 - float(rt) * 1000)
                break
        if t0ms is not None:
            break


def rel(clock):
    """HH:mm:ss.SSS of a log line -> seconds since t0 (same day)."""
    h, mi, sec = clock.split(":")
    tod = (int(h) * 3600 + int(mi) * 60 + float(sec)) * 1000
    import time
    lt = time.localtime(t0ms / 1000)
    t0tod = (lt.tm_hour * 3600 + lt.tm_min * 60 + lt.tm_sec) * 1000 + t0ms % 1000
    d = (tod - t0tod) / 1000
    return d + 86400 if d < -43200 else d  # run crossed midnight


# generation -> {member: (joined at, partitions)}; who timed out when
generations = collections.defaultdict(dict)
last_gen = {}
kicked = []
first_poll = None
done = collections.Counter()
errors = collections.Counter()
timeouts, gens, lost, backoffs, poll_errors = 0, set(), 0, 0, 0
for f in members:
    for line in open(f, errors="replace"):
        if m := re.search(r" done +(p\d+@\d+)", line):
            done[m.group(1)] += 1
        if m := re.search(r" error +(\w+Exception)", line):
            errors[m.group(1)] += 1
        if m := re.search(r"commit=deferred (\w+Exception)", line):
            errors[m.group(1) + "（延后重提）"] += 1
        if "poll timeout has expired. this means" in line.lower():
            timeouts += 1
        if m := re.search(r"clientId=([\w-]+),.*Successfully joined group with generation Generation\{generationId=(\d+)", line):
            g = int(m.group(2))
            gens.add(g)
            last_gen[m.group(1)] = g
            generations[g][m.group(1)] = [rel(line.split()[0]), None]
        if m := re.match(r"(\S+) t= *[\d.]+ (\S+) +assigned +(\[[^\]]*\])", line):
            if m.group(2) in last_gen:
                generations[last_gen[m.group(2)]][m.group(2)][1] = m.group(3)
        if re.match(r"\S+ t= *[\d.]+ \S+ +poll +\d+ records", line):
            tp = rel(line.split()[0])
            first_poll = tp if first_poll is None else min(first_poll, tp)
        if m := re.search(r"clientId=([\w-]+),.*[Cc]onsumer poll timeout has expired. This means", line):
            kicked.append((rel(line.split()[0]), m.group(1)))
        if re.search(r" lost +\[", line):
            lost += 1
        if " backoff " in line:
            backoffs += 1
        if " poll-error " in line:
            poll_errors += 1


if gen1_check:
    # clean start: the generation in force when work began already holds all 6 members
    live = [g for g in generations if max(v[0] for v in generations[g].values()) <= (first_poll or 0)]
    sys.exit(0 if live and len(generations[max(live)]) == 6 else 1)


def t(line):
    return float(re.search(r"t= *([\d.]+)", line).group(1))


samples = [l for l in open(f"{out}/{label}-probe.log") if " probe " in l and "state=" in l]
timeline, prev = [], None
for l in samples:
    st = re.search(r"state=(\S+)", l).group(1)
    mem = re.search(r"members=(\d+)", l).group(1)
    own = re.search(r"owners=(\[[^\]]*\])", l).group(1)
    key = (st, mem, own)
    if key != prev:
        timeline.append((t(l), st, mem, own, re.search(r"committed/end=(\[[^\]]*\])", l).group(1)))
        prev = key

# KIP-848: no JoinGroup generations; the probe shows the group epoch (bumped on every assignment change)
epochs = [int(m.group(1)) for l in samples if (m := re.search(r" epoch=(\d+)", l))]
owner_moves = collections.Counter()
for (_, _, _, own_a, _), (_, _, _, own_b, _) in zip(timeline, timeline[1:]):
    a = dict(re.findall(r"(p\d+):([\w-]+)", own_a))
    b = dict(re.findall(r"(p\d+):([\w-]+)", own_b))
    for p in set(a) | set(b):
        if a.get(p) and b.get(p) and a[p] != b[p]:
            owner_moves[p] += 1
not_stable = 0.0
for (t1, st, *_), (t2, *_) in zip(timeline, timeline[1:]):
    if st.upper() != "STABLE":
        not_stable += t2 - t1
# every completed rebalance bumps the generation; the probe's 1 s samples miss the short ones
rebalances = len(generations)

end = None
for l in samples:
    pairs = re.findall(r"p\d+:(-|\d+)/(\d+)", l.split("committed/end=")[-1])
    if pairs and all(c == e and int(e) > 0 for c, e in pairs):
        end = t(l)
        break

print("  组的时间线（状态 / 成员数 / 主人 / 已提交/末尾）：")
for t1, st, mem, own, prog in timeline:
    print(f"    {t1:6.1f}s  {st:<19} {mem}  {own:<22} {prog}")
print("  每个 generation（完成时刻 / 成员 / 拿到分区的成员；★ = 这一代之前刚 poll 超时的成员不在其中）：")
prev_t = -1
for g in sorted(generations):
    mem = generations[g]
    at = max(v[0] for v in mem.values())
    owners = " ".join(f"{p}→{c}" for c, (_, p) in sorted(mem.items()) if p and p != "[]")
    recent = sorted({c for tk, c in kicked if prev_t < tk <= at})
    missing = [c for c in recent if c not in mem]
    flag = f"  ★ 没赶上：{' '.join(missing)}" if missing else ""
    print(f"    gen {g:<3} {at:6.1f}s  {len(mem)} 人  {owners}{flag}")
    prev_t = at
total, uniq = sum(done.values()), len(done)
print(f"  处理 {total} 次，不同的记录 {uniq} 条，重复处理 {total - uniq} 次")
print(f"  rebalance {rebalances} 次（不在 Stable 共 {not_stable:.0f} 秒），generation "
      f"{min(gens) if gens else '-'}→{max(gens) if gens else '-'}，poll 超时 {timeouts} 次，"
      f"lost {lost} 次，退避 {backoffs} 次")
print(f"  提交失败：{dict(errors) if errors else '无'}")
if epochs:
    print(f"  848 组 epoch {min(epochs)}→{max(epochs)}（涨了 {len(set(epochs)) - 1} 次，探针看到的）；"
          f"分区换主人（探针看到的）：{dict(owner_moves) or '无'}；poll() 抛 IllegalStateException {poll_errors} 次")
if label == "e-stop":
    pass  # data keeps arriving: "all committed" means nothing here
elif end is not None:
    since = f"（开始处理后 {end - first_poll:.1f} 秒）" if first_poll is not None else ""
    print(f"  第 {end:.1f} 秒全部提交{since}")
else:
    print("  没有全部提交")
