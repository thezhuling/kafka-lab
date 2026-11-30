#!/usr/bin/env bash
# E1.2 BufferPool slots.
#
# The accumulator's memory (buffer.memory) is handed out in batch.size pieces, and a batch keeps
# its piece until the broker has answered. buffer.memory=128 MB / batch.size=64 MB = 2 slots: one
# batch in flight, one filling. When the broker answers more slowly than linger.ms, the third
# batch has no memory: send() blocks the calling (business) thread, up to max.block.ms, and after
# that the record fails — through the callback, not as an exception from send().
#
# Fault: 200 ms extra latency on every packet the broker sends (tc netem from a sidecar in the
# broker's network namespace), from t=10 s to t=30 s of a 40 s run at 3400 records/s.
# Topic lab-bigbatch allows ~95 MB batches, so the oversized-batch failure of E1.2b cannot mix in.
. "$(dirname "$0")/lib.sh"
CSV="${DATA}/e1-2.csv"
rm -f "${CSV}"
DELAY=${DELAY:-200ms}
trap 'netem del root 2>/dev/null || true' EXIT

run() {
  local label=$1
  shift
  local log="${DATA}/e1-2-${label}.log"
  section "${label}: $*"
  # metrics.sample.window.ms=2000: client metrics are windowed averages (default 2 x 30 s);
  # match the window to the 2 s rows so a row shows those 2 s, not the last minute.
  lab producer --topic=lab-bigbatch --duration=40 --rate=3400 --interval=2 --linger.ms=50 \
    --buffer.memory=134217728 --metrics.sample.window.ms=2000 \
    --csv="${CSV}" --label="${label}" "$@" > "${log}" 2>&1 &
  local pid=$!
  sleep 10
  # limit: netem's queue defaults to 1000 packets; delay, don't drop.
  netem add root netem delay "${DELAY}" limit 10000
  echo "  $(date +%T) +${DELAY} on broker egress"
  sleep 20
  netem del root
  echo "  $(date +%T) latency removed"
  wait "${pid}" || true
  echo "  elapsed  sent/2s  send()max  pool-wait  waiting  avail     queue-time  batch       ack-p99"
  grep -E "^[0-9:]{8} +[0-9]+s" "${log}" | perl -ne '
    /\s(\d+)s sent=\d+\s+\(\+(\d+)\).*send\(\) max ([\d.]+) ms.*p99 ([\d.]+) ms.*queue-time ([\d.]+) ms, batch (\d+) B.*pool wait ([\d.]+), waiting ([\d.]+), avail ([\d.]+) MB/
      and $1 >= 6 && $1 <= 36
      and printf "  %5ss  %7d  %8.1f  %9.3f  %7.0f  %5.1f MB  %8.1f ms  %8.0f KB  %7.0f ms\n",
                 $1, $2, $3, $7, $8, $9, $5, $6 / 1024, $4'
  sed -n '/^summary/,$p' "${log}" | grep -vE "partition runs|records per partition" | sed 's/^/  /'
}

run batch64MB --batch.size=67108864 --max.block.ms=10000
run batch256KB --batch.size=262144 --max.block.ms=10000
# Same, with a 4 MB socket send buffer instead of the client's 128 KB default: at 200 ms RTT a
# connection carries at most send.buffer.bytes per round trip (128 KB / 0.2 s ≈ 640 KB/s).
run batch256KB-sndbuf4MB --batch.size=262144 --max.block.ms=10000 --send.buffer.bytes=4194304
run batch64MB-maxblock100ms --batch.size=67108864 --max.block.ms=100
