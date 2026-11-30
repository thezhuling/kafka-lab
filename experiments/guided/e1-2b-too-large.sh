#!/usr/bin/env bash
# Guided version of E1.2b: batch.size above the broker's message limit, one run at a time.
# Logs go to target/guided/.
#
#   experiments/guided/e1-2b-too-large.sh setup | small | big-new | big-new-idem | big-old | clean
#
# Each run: 30 s at 3400 records/s, no fault injection. The topic keeps the default 1 MB limit.
. "$(dirname "$0")/../lib.sh"
TOPIC="${TOPIC:-deep-toolarge}"
OUT="${OUT:-${LAB}/target/guided/e1-2b-too-large}"
mkdir -p "${OUT}"

run() {
  local label=$1 profile=$2
  shift 2
  local log="${OUT}/${label}.log"
  echo "开始：${label}（$*），30 秒到 2 分钟"
  # `env` so an empty LAB_PROFILE is simply the main line.
  env LAB_PROFILE="${profile}" "${LAB}/bin/lab" producer --topic="${TOPIC}" --duration=30 --rate=3400 --interval=10 \
    --linger.ms=50 --buffer.memory=134217728 --max.block.ms=10000 "$@" > "${log}" 2>&1 || true
  echo
  grep -E "Kafka version" "${log}" | sed -E 's/.*Kafka version: /客户端版本：/'
  grep -E "^[[:space:]]+enable\.idempotence =" "${log}" | sed -E 's/^[[:space:]]+/配置：/'
  echo
  echo " 时间    已放进箱子     已确认     失败  send最长ms  可用内存MB"
  grep -E "^[0-9:]{8} +[0-9]+s" "${log}" | perl -ne '
    /\s(\d+)s sent=(\d+)\s+\(\+\d+\) acked=(\d+)\s+failed=(\d+).*send\(\) max ([\d.]+) ms.*avail ([\d.]+) MB/
      and printf "%4ss  %10d  %9d  %7d  %10.1f  %10.1f\n", $1, $2, $3, $4, $5, $6'
  echo
  echo "客户端告警次数："
  grep -E "WARN|ERROR" "${log}" | grep -oE "Error: [A-Z_]+" | sort | uniq -c | sed 's/^/  /' || true
  [ -z "$(grep -E "WARN|ERROR" "${log}" || true)" ] && echo "  无"
  echo
  sed -n '/^summary/,$p' "${log}" | grep -v "partition runs"
}

case "${1:-}" in
  setup)        ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${TOPIC}" --partitions 10 ;;
  small)        run small "" --batch.size=262144 ;;
  big-new)      run big-new "" --batch.size=67108864 --enable.idempotence=false ;;
  big-new-idem) run big-new-idem "" --batch.size=67108864 ;;
  big-old)      run big-old prod-fidelity --batch.size=67108864 ;;
  clean)        ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --topic "${TOPIC}"; rm -rf "${OUT}" ;;
  *)            echo "用法：$0 setup|small|big-new|big-new-idem|big-old|clean" >&2; exit 2 ;;
esac
