"""Summary of one e2-4-rolling-restart.sh run, from the member logs (a, a2, b, b2, c), the probe and
the events file: generations (rebalances), per-partition stalls in each restart window, whether the
JVM that was not restarted lost or moved partitions, duplicates, group size, poll timeouts, fencing."""
import collections
import glob
import re
import sys

out, label = sys.argv[1], sys.argv[2]
LINE = re.compile(r"^\S+ t= *([\d.]+) (\S+) +(\S+) +(.*)$")
STALL = 1.0  # a gap between two records of a partition longer than this counts as a stall

events = []  # (t, text)
for line in open(f"{out}/{label}-events.log"):
    if m := re.match(r"EVENT t=([\d.]+) (.*)", line):
        events.append((float(m.group(1)), m.group(2).strip()))


def ev(prefix):
    return next((t for t, e in events if e.startswith(prefix)), None)


t_end = ev("END")
t_term_a, t_term_b = ev("TERM a"), ev("TERM b")
t_clash = ev("START c")
# exact names only: the glob for s-range also matches s-range-busy-a.log, s-range-362-a.log, ...
logs = {m.group(1): f for f in glob.glob(f"{out}/{label}-*.log")
        if (m := re.fullmatch(rf".*/{re.escape(label)}-(\w+)\.log", f))}
jvm_logs = {k: v for k, v in logs.items() if k in ("a", "a2", "b", "b2", "c")}

done_at = collections.defaultdict(list)  # partition -> [(t, offset, member)]
seen = collections.Counter()
gens = {}  # generation -> first t a member joined it
joins = []  # (t, member, generation)
revoked, lost, fenced, timeouts, commit_fail, assigned = [], [], [], [], [], []
owns = []  # (t, member, partitions it owns after this assignment)
skip_batches = 0
for jvm, f in sorted(jvm_logs.items()):
    for line in open(f, errors="replace"):
        if m := LINE.match(line):
            t, member, what, rest = float(m.group(1)), m.group(2), m.group(3), m.group(4)
            tag = f"{jvm}:{member}"
            if what == "done":
                pm = re.match(r"p(\d+)@(\d+)", rest)
                p, off = int(pm.group(1)), int(pm.group(2))
                lm = re.search(r"lag=(-?\d+)", rest)
                done_at[p].append((t, off, member, int(lm.group(1)) / 1000 if lm else None))
                seen[(p, off)] += 1
            elif what == "revoked" and rest != "[]":
                revoked.append((t, tag, rest))
            elif what == "lost":
                lost.append((t, tag, rest.split(" (")[0]))
            elif what == "fenced":
                fenced.append((t, tag))
            elif what == "commit" and rest.startswith("FAIL"):
                commit_fail.append((t, tag, rest.split(":")[0]))
            elif what == "assigned":
                gm = re.search(r"generation (-?\d+)", rest)
                assigned.append((t, tag, rest.split(" (")[0], int(gm.group(1)) if gm else None))
                if nm := re.search(r"\(now \[([^\]]*)\]", rest):
                    owns.append((t, member, {int(x.strip()[1:]) for x in nm.group(1).split(",") if x.strip()}))
            continue
        # client log lines (slf4j simple): time is wall clock, not t; joins carry the generation
        if m := re.search(r"clientId=([\w-]+),.*Successfully joined group with generation Generation\{generationId=(\d+)",
                          line):
            joins.append((m.group(1), int(m.group(2)), jvm))
        if "poll timeout has expired" in line.lower():
            cm = re.search(r"clientId=([\w-]+)", line)
            timeouts.append(f"{jvm}:{cm.group(1) if cm else '?'}")

# generations as seen by the members' own "assigned" lines (they carry t)
for t, tag, parts, g in sorted(assigned):
    if g is not None and g not in gens:
        gens[g] = t


def owner_before(t):
    """partition -> member that last handled it before t."""
    own = {}
    for p, rows in done_at.items():
        prior = [r for r in rows if r[0] < t]
        if prior:
            own[p] = max(prior)[2]
    return own


def stalls(t1, t2):
    """partition -> (longest gap in [t1, t2], stalled seconds = sum of gaps > STALL)."""
    res = {}
    for p in sorted(done_at):
        times = sorted({r[0] for r in done_at[p] if t1 - 5 <= r[0] <= t2})
        # gaps that overlap the window, measured from the last record before t1
        before = [r[0] for r in done_at[p] if r[0] < t1]
        if before:
            times = sorted(set(times) | {max(before)})
        if times:
            times.append(t2)  # the stall still running at the end of the window counts too
        gaps = [(b - a, a) for a, b in zip(times, times[1:]) if b >= t1]
        longest = max(gaps, default=(0.0, None))
        res[p] = (longest[0], sum(g for g, _ in gaps if g > STALL), longest[1])
    return res


def owned_before(t):
    """member -> partitions it owned just before t (from the members' "assigned ... (now [...])" lines)."""
    cur = {}
    for tt, member, parts in sorted(owns, key=lambda x: x[0]):
        if tt < t:
            cur[member] = parts
    return cur


def group_idle(parts, t1, t2):
    """longest time in [t1, t2] in which none of these partitions had a record handled (both ends count).

    Under backlog a member with two partitions works through one partition's 200-record batch (20 s)
    before the other, so a single partition idles ~20 s even with no restart; the group view does not."""
    if not parts:
        return 0.0, None
    ts = [t1] + sorted(r[0] for p in parts for r in done_at.get(p, []) if t1 < r[0] <= t2) + [t2]
    g, at = max((b - a, a) for a, b in zip(ts, ts[1:]))
    return g, at


def max_lag(t1, t2):
    """partition -> largest end-to-end delay (s) of a record handled in [t1, t2]."""
    return {p: max((r[3] for r in rows if t1 <= r[0] <= t2 and r[3] is not None), default=0.0)
            for p, rows in done_at.items()}


def moves(t1, t2):
    """partition -> number of owner changes among records handled in [t1, t2]."""
    res = {}
    for p, rows in done_at.items():
        seq = [r[2] for r in sorted(rows) if t1 <= r[0] <= t2]
        res[p] = sum(1 for a, b in zip(seq, seq[1:]) if a != b)
    return res


# probe: group state and member count over time
probe = []
for line in open(logs["probe"], errors="replace"):
    if m := re.search(r"t= *([\d.]+) probe +state=(\S+) +members=(\d+) +owners=(\[[^\]]*\]) committed/end=(\[[^\]]*\])",
                      line):
        probe.append((float(m.group(1)), m.group(2), int(m.group(3)), m.group(4), m.group(5)))

total, uniq = sum(seen.values()), len(seen)
print(f"  事件：{'；'.join(f'{t:.1f}s {e}' for t, e in events)}")
print("  组（探针每秒一次，只列变化）：")
prev = None
for t, st, n, own, prog in probe:
    if (st, n, own) != prev:
        print(f"    {t:6.1f}s  {st:<19} {n} 人  {own}")
        prev = (st, n, own)
not_stable = sum(t2 - t1 for (t1, st, *_), (t2, *_) in zip(probe, probe[1:]) if st.upper() != "STABLE")
sizes = [n for _, _, n, _, _ in probe]
print(f"  不在 Stable 共 {not_stable:.0f} 秒；组里成员数 {min(sizes) if sizes else '-'}–{max(sizes) if sizes else '-'}")
g_sorted = sorted(gens.items())
print("  generation（成员 assigned 日志里第一次出现的时刻）："
      + "，".join(f"gen {g} @{t:.1f}s" for g, t in g_sorted))
start = ev("STARTED")
epochs = []  # KIP-848: (t, group epoch) from the probe; the members' "generation" is their own member epoch
for line in open(logs["probe"], errors="replace"):
    if m := re.search(r"t= *([\d.]+) probe .* epoch=(\d+)", line):
        epochs.append((float(m.group(1)), int(m.group(2))))
if epochs:
    seen_e, changes = None, []
    for t, e in epochs:
        if e != seen_e:
            changes.append((t, e))
            seen_e = e
    after = [c for c in changes if start is not None and c[0] > start + 1]
    print(f"  848 组 epoch（探针，变化时刻）：" + "，".join(f"{e}@{t:.1f}s" for t, e in changes)
          + f"；开跑之后涨了 {len(after)} 次（成员日志里的 generation 是各自的 member epoch，不是组的）")
elif start is not None:
    after = [g for g, t in g_sorted if t > start + 1]
    print(f"  开跑之后 rebalance {len(after)} 次（generation 涨了几次）")
print("  assigned（含静态成员同名回来、generation 不变的那种）：")
for t, tag, parts, g in sorted(assigned):
    print(f"    {t:6.1f}s  {tag:<8} {parts:<14} gen {g}")
if revoked:
    print("  revoked：" + "；".join(f"{t:.1f}s {tag} {p}" for t, tag, p in revoked))
if lost:
    print("  lost：" + "；".join(f"{t:.1f}s {tag} {p}" for t, tag, p in lost))
if fenced:
    print("  fenced：" + "；".join(f"{t:.1f}s {tag}" for t, tag in fenced))

windows = []
if t_term_a is not None:
    windows.append(("重启 a", t_term_a, t_term_b if t_term_b is not None else t_end))
if t_term_b is not None:
    windows.append(("重启 b", t_term_b, t_end))
if t_clash is not None:
    windows.append(("起 c（撞名）", t_clash, t_end))
base = max_lag(start + 2, t_term_a if t_term_a is not None else (t_clash or t_end)) if start is not None else {}
if base:
    print("  基线（开跑后到第一次操作）每个分区最大延迟：" + "  ".join(f"p{p} {v:.1f}s" for p, v in sorted(base.items())))
for name, t1, t2 in windows:
    own = owner_before(t1)
    st = stalls(t1, t2)
    lg = max_lag(t1, t2)
    mv = moves(t1 - 1, t2)
    own_now = owned_before(t1)
    who = "a" if name != "重启 b" else "b"
    mine = set().union(*[ps for m, ps in own_now.items() if m.startswith(who)]) if own_now else set()
    other = set(range(6)) - mine
    gi, gat = group_idle(mine, t1, t2)
    oi, oat = group_idle(other, t1, t2)
    fmt = lambda g, at: f"{g:.1f} s" + (f"@{at:.1f}" if at is not None else "")
    print(f"  {name}（{t1:.1f}–{t2:.1f}s）按组（重启前的分配，一条都没处理的最长时间，含窗口末尾）："
          f"{who} 的分区 {sorted(mine)} {fmt(gi, gat)}；另一边 {sorted(other)} {fmt(oi, oat)}")
    print(f"  {name}（{t1:.1f}–{t2:.1f}s）每个分区：原主人 / 最大延迟（写入到处理完）/ 最长处理间隔（从几秒起，含窗口末尾；积压时单分区本来就有约 20 s 轮换空档，看上面按组的）/ 换主人次数")
    for p in sorted(st):
        longest, _, at = st[p]
        at_s = f"@{at:.1f}" if at is not None else ""
        print(f"    p{p}  {own.get(p, '-'):<4}  {lg.get(p, 0):5.1f} s  {longest:5.1f} s{at_s:<8}  {mv.get(p, 0)} 次")

print(f"  处理 {total} 次，不同的记录 {uniq} 条，重复 {total - uniq} 次")
if timeouts:
    print(f"  poll 超时 WARN {len(timeouts)} 次：{collections.Counter(timeouts)}")
if commit_fail:
    print(f"  批量提交失败 {len(commit_fail)} 次：{collections.Counter(c for _, _, c in commit_fail)}")
if probe:
    first, last = probe[0][4], probe[-1][4]
    print(f"  已提交/末尾：开头 {first}  →  结尾 {last}")
