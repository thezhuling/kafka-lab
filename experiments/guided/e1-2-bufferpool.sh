#!/usr/bin/env bash
# Guided version of E1.2 BufferPool slots: one run at a time, with a short table for the learner.
# Logs go to target/guided/.
#
#   experiments/guided/e1-2-bufferpool.sh setup | big | small | big-fast | clean
#
# Each run: 40 s at 3400 records/s, with 200 ms extra latency on broker egress for 20 s of it.
. "$(dirname "$0")/../lib.sh"
TOPIC="${TOPIC:-deep-bufferpool}"
OUT="${OUT:-${LAB}/target/guided/e1-2-bufferpool}"
mkdir -p "${OUT}"

run() {
  local label=$1; shift
  local log="${OUT}/${label}.log"
  trap 'netem del root 2>/dev/null || true' EXIT
  echo "开始：${label}（$*），约 45 秒"
  lab producer --topic="${TOPIC}" --duration=40 --rate=3400 --interval=2 --linger.ms=50 \
    --buffer.memory=134217728 --metrics.sample.window.ms=2000 "$@" > "${log}" 2>&1 &
  local pid=$!
  sleep 10
  netem add root netem delay 200ms limit 10000
  echo "$(date +%T) broker 开始变慢"
  sleep 20
  netem del root
  echo "$(date +%T) broker 恢复"
  wait "${pid}" || true
  echo
  echo " 时间   2秒发出  send最长ms  等内存线程  可用内存MB  batch大小KB"
  grep -E "^[0-9:]{8} +[0-9]+s" "${log}" | perl -ne '
    /\s(\d+)s sent=\d+\s+\(\+(\d+)\).*send\(\) max ([\d.]+) ms.*batch (\d+) B.*waiting ([\d.]+), avail ([\d.]+) MB/
      and $1 >= 2 && $1 <= 36
      and printf "%4ss  %7d  %10.1f  %10.0f  %10.1f  %11.0f\n", $1, $2, $3, $5, $6, $4 / 1024'
  echo
  sed -n '/^summary/,$p' "${log}" | grep -vE "partition runs|records per partition"
}

case "${1:-}" in
  setup)    ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${TOPIC}" --partitions 10 \
              --config max.message.bytes=100000000 ;;
  big)      run big --batch.size=67108864 --max.block.ms=10000 ;;
  small)    run small --batch.size=262144 --max.block.ms=10000 ;;
  big-fast) run big-fast --batch.size=67108864 --max.block.ms=100 ;;
  clean)    ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --topic "${TOPIC}"; rm -rf "${OUT}" ;;
  *)        echo "用法：$0 setup|big|small|big-fast|clean" >&2; exit 2 ;;
esac
