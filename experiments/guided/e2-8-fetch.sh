#!/usr/bin/env bash
# Guided version of E2.8: what the fetch parameters change, and what max.poll.records does not.
# Logs go to target/guided/.
# Runs are serial on purpose (latency and request counts are sensitive to load on the single broker);
# do not run this next to other experiments.
#
#   single node only:
#   experiments/guided/e2-8-fetch.sh s-500 | s-50 | s-5
#                                    l-default | l-min64k | l-min64k-w100 | h-default | h-min64k
#                                    all | clean
#
# One consumer (one JVM, one member, classic, kafka-clients 4.2.1), 3 partitions, records ~1 KB
# (uncompressed), auto commit; a metrics line every second (fetch requests, bytes, polls, delay).
#   s-*   slicing: 60 000 records (~60 MB) written first, handled without delay (process 0), until all
#         are read. max.poll.records 500 (default) / 50 / 5: does the number of fetch requests change,
#         or only the number of poll() calls? (experiment 8's fix was "smaller max.poll.records")
#   l-*   low traffic, 10 records/s for 60 s: end-to-end delay (handled minus CreateTime) and fetch
#         requests per second.  default: fetch.min.bytes 1, fetch.max.wait.ms 500;
#         min64k: fetch.min.bytes 65536 (more than 6 s of traffic), wait 500; min64k-w100: wait 100.
#   h-*   high traffic, 5000 records/s (~5 MB/s) for 60 s: default vs min64k.
# The first 10 s of the l-* / h-* runs are warm-up and do not count in the delay figures.
. "$(dirname "$0")/../lib.sh"
OUT="${OUT:-${LAB}/target/guided/e2-8-fetch}"
mkdir -p "${OUT}"

if [ "${KAFKA_CONTAINER}" != bootcamp-kafka ]; then
  echo "这课用单节点：docker stop bootcamp-kafka-1 bootcamp-kafka-2 bootcamp-kafka-3 && docker start bootcamp-kafka bootcamp-kafka-ui" >&2
  exit 1
fi

RUNS=(s-500 s-50 s-5 l-default l-min64k l-min64k-w100 h-default h-min64k)

now_ms() {
  perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'
}

PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do
    [ -n "${p}" ] && kill -TERM "${p}" 2>/dev/null || true
  done
  for p in "${PIDS[@]:-}"; do
    [ -n "${p}" ] && { wait "${p}"; } 2>/dev/null || true
  done
  PIDS=()
}
trap cleanup EXIT

fresh() {
  ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "${GROUP}" >/dev/null 2>&1 || true
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${TOPIC}" >/dev/null 2>&1 || true
  for _ in $(seq 60); do
    ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list 2>/dev/null | grep -qx "${TOPIC}" || break
    sleep 1
  done
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${TOPIC}" \
        --partitions 3 --replication-factor 1 >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "建不了 topic ${TOPIC}" >&2
  return 1
}

start() {
  TOPIC="deep-fetch-${LABEL}"
  GROUP="deep-fetch-${LABEL}"
  rm -f "${OUT}/${LABEL}"-*.log
  fresh || exit 1
  T0=$(now_ms)
}

consumer() { # consumer [options]: the one member, in the background
  LAB_JAVA_OPTS="-Xms256m -Xmx512m" "${LAB}/bin/lab" consumer --topic="${TOPIC}" --group.id="${GROUP}" --t0="${T0}" \
    --name=f --commit=auto --quiet=true --pos-ms=600000 --metrics-ms=1000 "$@" > "${OUT}/${LABEL}-consumer.log" 2>&1 &
  PIDS+=($!)
}

slicing() { # slicing <max.poll.records>
  start
  echo "开始：${LABEL}（先写 60000 条 × 1 KB，max.poll.records=$1，处理不耗时）"
  lab producer --topic="${TOPIC}" --count=60000 --rate=0 --key=seq --size=1000 --interval=60 \
    > "${OUT}/${LABEL}-producer.log" 2>&1
  echo "WRITTEN t=$(( ($(now_ms) - T0) / 1000 ))" >> "${OUT}/${LABEL}-producer.log"
  consumer --max.poll.records="$1"
  local i
  for ((i = 0; i < 120; i++)); do
    sleep 1
    grep ' metrics ' "${OUT}/${LABEL}-consumer.log" 2>/dev/null | tail -1 | grep -qE ' records=60000 ' && break
  done
  sleep 2
  cleanup
  report
}

steady() { # steady <records/s> [consumer options]: 70 s of traffic, the first 10 s are warm-up
  local rate=$1
  shift
  start
  echo "开始：${LABEL}（每秒 ${rate} 条 × 1 KB，70 秒，前 10 秒热身；$*）"
  consumer --e2e-from=$(( $(now_ms) + 15000 )) "$@"
  sleep 5 # joined and fetching before the first record
  echo "TRAFFIC t=$(( ($(now_ms) - T0) / 1000 )) warmup-until-epoch=$(( $(now_ms) + 10000 ))" > "${OUT}/${LABEL}-producer.log"
  lab producer --topic="${TOPIC}" --rate="${rate}" --duration=70 --key=seq --size=1000 --interval=60 \
    >> "${OUT}/${LABEL}-producer.log" 2>&1
  sleep 3
  cleanup
  report
}

report() {
  python3 "${LAB}/experiments/guided/e2-8-report.py" "${OUT}" "${LABEL}"
}

run() {
  LABEL=$1
  case "${LABEL}" in
    s-500) slicing 500 ;;
    s-50) slicing 50 ;;
    s-5) slicing 5 ;;
    l-default) steady 10 ;;
    l-min64k) steady 10 --fetch.min.bytes=65536 ;;
    l-min64k-w100) steady 10 --fetch.min.bytes=65536 --fetch.max.wait.ms=100 ;;
    h-default) steady 5000 ;;
    h-min64k) steady 5000 --fetch.min.bytes=65536 ;;
    *) return 1 ;;
  esac
}

case "${1:-}" in
  all)
    for r in "${RUNS[@]}"; do
      echo "===== ${r}"
      "$0" "${r}"
    done
    ;;
  clean)
    for t in "${RUNS[@]}"; do
      ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "deep-fetch-${t}" >/dev/null 2>&1 || true
      ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "deep-fetch-${t}" >/dev/null 2>&1 || true
    done
    echo "deep-fetch-* topic 和组已删"
    ;;
  *)
    "${LAB}/bin/lab" consumer --help >/dev/null 2>&1 || true
    run "${1:-}" || { sed -n '2,24p' "$0"; exit 2; }
    ;;
esac
