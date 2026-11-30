"""Summary of one e2-6-commit-fence.sh run: A's late batch commit (refused?), the blind recommit
(accepted? while owning what?), the committed offset of p0 over time (did it go backwards?), and the
replay when A takes over after B is killed."""
import collections
import re
import sys

out, label = sys.argv[1], sys.argv[2]
LINE = re.compile(r"^\S+ t= *([\d.]+) (\S+) +(\S+) +(.*)$")


def lines(name):
    try:
        return open(f"{out}/{label}-{name}.log", errors="replace").read().splitlines()
    except FileNotFoundError:
        return []


events = [(float(m.group(1)), m.group(2).strip()) for l in lines("events")
          if (m := re.match(r"EVENT t=([\d.]+) (.*)", l))]


def ev(prefix):
    return next((t for t, e in events if e.startswith(prefix)), None)


t_kill = ev("KILL B")
kill_text = next((e for t, e in events if e.startswith("KILL B")), "")

seen = collections.Counter()
a_rows, b_rows, timeouts = [], [], []
for name, rows in (("a", a_rows), ("b", b_rows)):
    for l in lines(name):
        if m := LINE.match(l):
            t, what, rest = float(m.group(1)), m.group(3), m.group(4)
            rows.append((t, what, rest))
            if what == "done" and (dm := re.match(r"p0@(\d+)", rest)):
                seen[int(dm.group(1))] += 1
        elif "poll timeout has expired" in l.lower():
            timeouts.append(name)
        elif re.search(r"\b(STALE_MEMBER_EPOCH|UNKNOWN_MEMBER_ID|ILLEGAL_GENERATION|FENCED_MEMBER_EPOCH)\b", l):
            rows.append((None, "client", l.split(" - ")[-1][:200]))


def first(rows, what, after=-1.0, pred=lambda r: True):
    return next((r for r in rows if r[0] is not None and r[0] > after and r[1] == what and pred(r[2])), None)


print(f"  事件：{'；'.join(f'{t:.1f}s {e}' for t, e in events)}")
fail = first(a_rows, "commit", pred=lambda r: r.startswith("FAIL"))
ok = first(a_rows, "commit", pred=lambda r: r.startswith("ok"))
if fail:
    print(f"  A 的批量提交 {fail[0]:.1f}s：{fail[2][:230]}")
elif ok:
    print(f"  A 的批量提交 {ok[0]:.1f}s 成功了（没被踢？）：{ok[2]}")
for t, what, rest in a_rows:
    if what == "recommit":
        print(f"  A 盲目重提 {t:.1f}s：{rest[:230]}")
print(f"  poll 超时 WARN：{collections.Counter(timeouts) or '无'}")
for name, rows in (("A", a_rows), ("B", b_rows)):
    for t, what, rest in rows:
        if t is not None and what in ("assigned", "revoked", "lost", "start-pos"):
            print(f"    {name} {t:6.1f}s {what:<9} {rest[:120]}")
client_errs = [rest for t, what, rest in a_rows + b_rows if what == "client"]
if client_errs:
    print("  客户端日志里的错误码（前 5 条）：")
    for c in client_errs[:5]:
        print(f"    {c}")

# committed offset of p0 over time, from the probe (every 200 ms, printed on change)
probe = []
for l in lines("probe"):
    if m := re.search(r"t= *([\d.]+) probe +state=(\S+) +members=(\d+) +owners=(\[[^\]]*\]) "
                      r"committed/end=\[p0:(-|\d+)/(\d+)\](.*)$", l):
        probe.append((float(m.group(1)), m.group(2), int(m.group(3)), m.group(4),
                      None if m.group(5) == "-" else int(m.group(5)), m.group(7).strip()))
print("  p0 已提交位点（探针每 0.2 秒，只列变化）：")
prev, backs = None, []
for t, st, n, own, c, extra in probe:
    if c != (prev[4] if prev else "x") or (prev and (st, own) != (prev[1], prev[3])):
        mark = ""
        if prev and prev[4] is not None and c is not None and c < prev[4]:
            mark = f"  ◀ 倒退 {prev[4] - c}"
            backs.append((t, prev[4], c))
        print(f"    {t:6.1f}s  {st:<12} {n} 人 {own:<12} {c if c is not None else '-':>6}  {extra}{mark}")
    prev = (t, st, n, own, c)
if backs:
    for t, a, b in backs:
        dur = next((tt - t for tt, *_r in [(r[0], r[4]) for r in probe if r[0] > t] if _r[0] is not None and _r[0] >= a), None)
        print(f"  ◀ {t:.1f}s 已提交位点从 {a} 倒退到 {b}（{a - b} 条）"
              + (f"，{dur:.1f}s 后才回到 ≥{a}" if dur is not None else "，之后没回到原值"))
else:
    print("  已提交位点没有倒退过")

# replay after the kill
m = re.search(r"last-done=(\d+)", kill_text)
b_last = int(m.group(1)) if m else None
m = re.search(r"committed-now=(\d+)", kill_text)
c_kill = int(m.group(1)) if m else None
take = first(a_rows, "start-pos", after=t_kill or 1e9)
if take and b_last is not None:
    sm = re.search(r"p0=(\d+)", take[2])
    start = int(sm.group(1))
    print(f"  杀 B（{t_kill:.1f}s）时：B 处理到 {b_last}，探针看到的已提交 {c_kill}")
    print(f"  A {take[0]:.1f}s 接手，从 {start} 开始：重放 {b_last + 1 - start} 条（B 处理到 {b_last} + 1 − {start}）")
else:
    print("  A 没在杀 B 后接手（看事件行）")
dups = sum(v - 1 for v in seen.values() if v > 1)
print(f"  处理过的不同记录 {len(seen)} 条，重复处理 {dups} 次（A 接手后很慢，只算到结束为止）")
