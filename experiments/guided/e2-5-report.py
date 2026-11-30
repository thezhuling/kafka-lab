#!/usr/bin/env python3
"""Summary of one e2-5-commit-sawtooth.sh run: e2-5-report.py <out dir> <label>.

Tool LAG = sum over partitions of (log end - committed), from the probe CSV (every 500 ms).
True lag = log end - position, position from the consumers' pos/start-pos/commit lines (every 200 ms),
taking at every probe sample the latest known position of each partition.
Only the measured window counts (EVENT MEASURE .. END, the KILL..restart stretch excluded for C runs
except in the crash section).
"""
import csv
import glob
import os
import re
import statistics
import sys

out, label = sys.argv[1], sys.argv[2]
base = os.path.join(out, label)

events = {}
for line in open(base + "-events.log"):
    m = re.match(r"EVENT epoch=(\d+) t=\S+ (\S+)", line)
    if m:
        events.setdefault(m.group(2), int(m.group(1)))

rows = []
with open(base + "-probe.csv") as f:
    for r in csv.DictReader(f):
        rows.append(r)
parts = sorted(int(k[1:]) for k in rows[0] if re.fullmatch(r"c\d+", k)) if rows else []

# consumer positions: (epoch, member log, {partition: position})
POS = re.compile(r"(pos|start-pos|commit)\s+.*?epoch=(\d+) sum=\d+((?: p\d+=-?\d+)+)")
positions = []  # (epoch, log, {p: pos})
commits = []  # (epoch, late, took)
for path in sorted(glob.glob(base + "-*.log")):
    log = path[len(base) + 1:-4]
    if log in ("events", "probe", "producer"):
        continue
    for line in open(path):
        m = POS.search(line)
        if m:
            pos = {int(p): int(o) for p, o in re.findall(r"p(\d+)=(-?\d+)", m.group(3))}
            positions.append((int(m.group(2)), log, pos))
        m = re.search(r"commit\s+tick ok late=(\d+) ms took=(\d+) ms epoch=(\d+)", line)
        if m:
            commits.append((int(m.group(3)), int(m.group(1)), int(m.group(2))))
positions.sort(key=lambda x: (x[0], x[1]))

measure, end, kill, restart = events.get("MEASURE"), events.get("END"), events.get("KILL"), events.get("START")


def true_lags(rows_):
    """[(epoch, true lag)] where every partition has a known position."""
    out_, latest, i = [], {}, 0
    for r in rows_:
        e = int(r["epoch_ms"])
        while i < len(positions) and positions[i][0] <= e:
            for p, o in positions[i][2].items():
                if o >= 0:
                    latest[p] = o
            i += 1
        if all(p in latest for p in parts):
            out_.append((e, int(r["end"]) - sum(latest[p] for p in parts)))
    return out_


def window(a, b):
    return [r for r in rows if a <= int(r["epoch_ms"]) <= b]


def peaks(rs):
    """LAG right before each big drop (a commit), drop = more than 30% of the window max.

    A run of consecutive falling samples counts as one drop: with several members the probe can sample
    between their commits (some partitions committed, others not), which would otherwise show up as an
    extra, lower peak."""
    lags = [int(r["lag"]) for r in rs]
    top = max(lags) if lags else 0
    out_ = []
    i = 0
    while i < len(lags) - 1:
        j = i
        while j < len(lags) - 1 and lags[j + 1] < lags[j]:
            j += 1
        if lags[i] - lags[j] > 0.3 * top and top > 1000:
            out_.append(lags[i])
        i = max(j, i + 1)
    return out_


def fmt(xs):
    return "[" + " ".join(str(x) for x in xs) + "]"


print(f"--- {label}")
if not rows or measure is None or end is None:
    print("  no data (run did not get to MEASURE/END)")
    sys.exit(0)

steady_end = kill if kill else end
w = window(measure, steady_end)
lags = [int(r["lag"]) for r in w]
pk = peaks(w)
per_part = max(int(r[f"e{p}"]) - int(r[f"c{p}"]) for r in w for p in parts)
states = sorted({r["state"] for r in w})
print(f"  window {len(w)} samples over {(steady_end - measure) / 1000:.0f} s, {len(parts)} partitions,"
      f" members {sorted({r['members'] for r in w})}, states {states}")
print(f"  tool LAG: max {max(lags)} min {min(lags)} mean {statistics.mean(lags):.0f} median {statistics.median(lags):.0f};"
      f" peaks before drops {fmt(pk)}; largest single-partition LAG {per_part}")
tl = [x for e, x in true_lags(w)]
if tl:
    ok = max(tl) < 1000
    print(f"  true lag (end - position): max {max(tl)} median {statistics.median(tl):.0f}"
          f" -> {'VALID' if ok else 'INVALID (consumer fell behind)'}")
cw = [c for c in commits if measure <= c[0] <= steady_end]
if cw:
    ticks = sorted({c[0] // 1000 for c in cw})
    print(f"  tick commits in window: {len(cw)} (members x ticks), distinct seconds {len(ticks)},"
          f" late median {statistics.median([c[1] for c in cw]):.0f} ms max {max(c[1] for c in cw)} ms,"
          f" took median {statistics.median([c[2] for c in cw]):.0f} ms max {max(c[2] for c in cw)} ms")
# commits as the probe sees them: samples where the committed sum changed (resolution = one probe period)
changes = [int(b["epoch_ms"]) for a, b in zip(rows, rows[1:]) if a["committed"] != b["committed"]]
cin = [e for e in changes if measure <= e <= steady_end]
if len(cin) > 1:
    gaps = [b - a for a, b in zip(cin, cin[1:])]
    print(f"  committed moved {len(cin)} times in window; gap mean {statistics.mean(gaps):.0f} ms"
          f" (min {min(gaps)} max {max(gaps)}, probe resolution ~500 ms)")
rate = None
if len(w) > 1:
    rate = (int(w[-1]["end"]) - int(w[0]["end"])) / ((int(w[-1]["epoch_ms"]) - int(w[0]["epoch_ms"])) / 1000)
    print(f"  produced {rate:.0f}/s in the window")

if kill:
    # replay: what the dead JVM had read (last position it logged) minus where the new one starts
    dead = [p for p in positions if p[1] == "c1" and p[0] <= kill]
    last = {}
    for e, _, pos in dead:
        last.update({p: o for p, o in pos.items() if o >= 0})
    last_e = dead[-1][0] if dead else None
    start = [p for p in positions if p[1] == "c2"]
    first = None
    for e, log, pos in positions:
        if log == "c2" and pos and all(o >= 0 for o in pos.values()):
            first = (e, pos)
            break
    committed_at_kill = None
    for r in rows:
        if int(r["epoch_ms"]) <= kill:
            committed_at_kill = int(r["committed"])
    print(f"  crash: kill at t={(kill - int(open(base + '-events.log').readline().split()[1])) / 1000:.1f} s,"
          f" tick phase {kill % 18000} ms; last pos line of c1 {kill - last_e if last_e else '?'} ms before kill")
    if first and set(first[1]) == set(last):
        replay = sum(last[p] - first[1][p] for p in last)
        print(f"  replay (c1 last position - c2 start position): {replay}"
              f" per partition {fmt([last[p] - first[1][p] for p in sorted(last)])};"
              f" c2 starts at committed? sum {sum(first[1].values())} vs probe committed {committed_at_kill}")
        print(f"  c2 owns partitions {(first[0] - kill) / 1000:.1f} s after kill"
              f" ({(first[0] - restart) / 1000:.1f} s after START c2)")
    else:
        print(f"  replay: could not pair positions (c1 {sorted(last)}, c2 {first})")
    before = [e for e in changes if e <= kill]
    nxt = [e for e in changes if e > kill]
    print(f"  committed last moved {(kill - before[-1]) / 1000:.1f} s before kill" if before else
          "  committed never moved before kill", end="")
    print(f", next moved {(nxt[0] - kill) / 1000:.1f} s after kill" if nxt else ", never moved after kill")
    after = window(kill, end)
    if after:
        mx = max(after, key=lambda r: int(r["lag"]))
        print(f"  after kill: tool LAG max {mx['lag']} at {(int(mx['epoch_ms']) - kill) / 1000:.1f} s after kill;"
              f" states {sorted({r['state'] for r in after})}")
        tla = true_lags(window(first[0] if first else kill, end))
        caught = next((e for e, x in tla if x < 1000), None)
        if caught:
            print(f"  true lag back under 1000 at {(caught - kill) / 1000:.1f} s after kill")
