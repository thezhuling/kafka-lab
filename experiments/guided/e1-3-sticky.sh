#!/usr/bin/env bash
# Guided version of E1.3: how long a producer without keys stays on one partition.
# Logs go to target/guided/.
#
#   experiments/guided/e1-3-sticky.sh setup | small | tiny | large-record | big | flat-out | clean
#
# The topic allows 100 MB batches, so that E1.2b's failure does not distort the 64 MB run.
. "$(dirname "$0")/../lib.sh"
TOPIC="${TOPIC:-deep-sticky}"
OUT="${OUT:-${LAB}/target/guided/e1-3-sticky}"
mkdir -p "${OUT}"

run() {
  local label=$1
  shift
  local log="${OUT}/${label}.log"
  echo "开始：${label}（$*）"
  lab producer --topic="${TOPIC}" --linger.ms=50 --interval=600 "$@" > "${log}" 2>&1 || true
  echo
  sed -n '/^summary/,$p' "${log}" | grep -E "^summary|partition runs|errors:" | perl -pe '
    s/^summary: sent=(\d+) acked=(\d+) failed=(\d+).* in ([\d.]+) s; ([\d.]+) MB.*/总条数 $1，确认 $2，失败 $3，耗时 $4 秒，共 $5 MB/;
    s/^\s*errors: /错误：/;
    s/^\s*partition runs: (\d+) runs; records\/run mean ([\d.]+) \(complete runs ([\d.]+)\), median (\d+), max (\d+); ≈ ([\d.]+) KB\/run.*/换分区前连续写：共 $1 段，每段条数 中位 $4，最大 $5；完整段平均 $6 KB/'
  sed -n '/^summary/,$p' "${log}" | grep "records per partition" | sed -E 's/^[[:space:]]*records per partition: /每个分区的条数：/'
}

case "${1:-}" in
  setup)        ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${TOPIC}" --partitions 10 \
                  --config max.message.bytes=100000000 ;;
  small)        run small --batch.size=262144 --size=1800 --rate=3400 --duration=20 ;;
  tiny)         run tiny --batch.size=16384 --size=1800 --rate=3400 --duration=20 ;;
  large-record) run large-record --batch.size=262144 --size=18000 --rate=340 --duration=20 ;;
  big)          run big --batch.size=67108864 --buffer.memory=268435456 --size=1800 --rate=3400 --duration=60 ;;
  flat-out)     run flat-out --batch.size=262144 --size=1800 --rate=0 --duration=5 ;;
  clean)        ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --topic "${TOPIC}"; rm -rf "${OUT}" ;;
  *)            echo "用法：$0 setup|small|tiny|large-record|big|flat-out|clean" >&2; exit 2 ;;
esac
