"""Summary of one e2-8-fetch.sh run, from the consumer's metrics lines (cumulative fetch requests,
bytes, records, polls) and its summary line (end-to-end delay after the warm-up)."""
import re
import sys

out, label = sys.argv[1], sys.argv[2]
rows = []
summary = None
for line in open(f"{out}/{label}-consumer.log", errors="replace"):
    if m := re.search(r" metrics +epoch=(\d+) fetches=(\d+) bytes=(\d+) records=(\d+) polls=(\d+) polled=(\d+)"
                      r" fetch-latency-avg=([\d.NaN]+) fetch-size-avg=([\d.NaN]+) records-per-request-avg=([\d.NaN]+)"
                      r" e2e n=(\d+) mean=([\d.]+) p50=([\d.]+) p99=([\d.]+) max=([\d.]+)", line):
        rows.append(dict(t=int(m.group(1)) / 1000, fetches=int(m.group(2)), bytes=int(m.group(3)),
                         records=int(m.group(4)), polls=int(m.group(5)), polled=int(m.group(6)),
                         lat=m.group(7), size=m.group(8), rpr=m.group(9), n=int(m.group(10)),
                         p50=float(m.group(12)), p99=float(m.group(13)), mx=float(m.group(14))))
    if " summary " in line:
        summary = line
if not rows:
    print("  没有 metrics 行")
    sys.exit(0)

last = rows[-1]
active = [r for r in rows if r["records"] > 0]
first_rec = active[0] if active else last
print(f"  一共：fetch 请求 {last['fetches']} 次，读到 {last['records']} 条 / {last['bytes'] / 1e6:.1f} MB，"
      f"poll() {last['polls']} 次（其中拿到记录的折算每次 {last['polled'] / max(1, last['polls']):.1f} 条）")
if last["fetches"]:
    print(f"  每次 fetch 平均 {last['bytes'] / last['fetches'] / 1e3:.0f} KB、{last['records'] / last['fetches']:.0f} 条；"
          f"每次 fetch 对应 poll() {last['polls'] / last['fetches']:.1f} 次")
if label.startswith("s-"):
    done = next((r for r in rows if r["records"] >= 60000), None)
    if done and active:
        # the line before the first one with records approximates the start of reading
        start = rows[max(0, rows.index(active[0]) - 1)]["t"]
        print(f"  读完 60000 条用了约 {done['t'] - start:.0f} 秒（按 1 秒一行的 metrics 估，误差 ±1 s）")
    nonempty = [r["polled"] for r in rows]
    print(f"  客户端窗口均值（最后一行，近 30 s）：fetch-size-avg {last['size']} B，records-per-request-avg {last['rpr']}，"
          f"fetch-latency-avg {last['lat']} ms")
else:
    # steady runs: requests per second over the measured part (after 10 s of warm-up)
    meas = [r for r in rows if r["n"] > 0]
    if len(meas) > 12:
        a, b = meas[10], meas[-2]
        secs = b["t"] - a["t"]
        print(f"  稳态（热身后约 {secs:.0f} 秒）：fetch {(b['fetches'] - a['fetches']) / secs:.1f} 次/秒，"
              f"poll() {(b['polls'] - a['polls']) / secs:.0f} 次/秒，"
              f"每次 fetch {(b['records'] - a['records']) / max(1, b['fetches'] - a['fetches']):.1f} 条")
    print(f"  客户端窗口均值（最后一行）：fetch-latency-avg {last['lat']} ms，fetch-size-avg {last['size']} B，"
          f"records-per-request-avg {last['rpr']}")
    if summary and (m := re.search(r"e2e-mean=([\d.]+) e2e-p50=([\d.]+) e2e-p99=([\d.]+) e2e-max=([\d.]+)", summary)):
        print(f"  端到端延迟（写入时刻到处理完，热身后）：平均 {m.group(1)} ms，p50 {m.group(2)}，p99 {m.group(3)}，最大 {m.group(4)}")
