#!/usr/bin/env bash
# Guided version of E1.5: what acks=0/1/all cost, and what one slow follower does to each.
# Logs go to target/guided/.
#
#   3-node cluster only:
#   experiments/guided/e1-5-acks.sh a-0 | a-1 | a-all
#                                   b-1 | b-all | b-all-256k
#                                   d-1 | d-all | d-all-inf1 | d-all-256k
#                                   all | clean
#
# Every run gets its own one-partition topic deep-acks-<run> with replicas 1,2,3 (leader kafka-1,
# which is also the active controller), recreated each time. 2000 records/s of ~400 bytes.
#
# Fault injection (undone on exit, Ctrl-C included):
#   b   every packet kafka-3 sends is 300 ms late (netem on kafka-3 only). kafka-3 is a follower;
#       its fetch requests reach the leader 300 ms late, so it copies new data 300 ms later.
#   d   the same with 30 ms.
# The producer talks only to the leader kafka-1, which is not slowed.
. "$(dirname "$0")/../lib.sh"
OUT="${OUT:-${LAB}/target/guided/e1-5-acks}"
mkdir -p "${OUT}"

if [ "${KAFKA_CONTAINER}" != bootcamp-kafka-1 ]; then
  echo "这课要 3 节点集群：docker stop bootcamp-kafka bootcamp-kafka-ui && docker start bootcamp-kafka-1 bootcamp-kafka-2 bootcamp-kafka-3" >&2
  exit 1
fi

# netem on kafka-3 (lib.sh's netem() targets kafka-1).
slow3() {
  docker run --rm --cap-add NET_ADMIN --network container:bootcamp-kafka-3 \
    nicolaka/netshoot:v0.16 tc qdisc "$1" dev eth0 root ${2:+netem delay $2}
}

fresh_topic() {
  local topic=$1
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${topic}" >/dev/null 2>&1 || true
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${topic}" \
        --replica-assignment 1:2:3 >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "建不了 topic ${topic}" >&2
  return 1
}

isr() {
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --describe --topic "$1" 2>/dev/null |
    grep -o 'Isr: [0-9,]*' || echo 'Isr: ?'
}

# run <label> <delay: none|300ms|30ms> <seconds to send> [producer options...]
run() {
  local label=$1 delay=$2 seconds=$3
  shift 3
  local topic="deep-acks-${label}" log="${OUT}/${label}.log" csv="${OUT}/${label}.csv"
  fresh_topic "${topic}"
  rm -f "${csv}"
  if [ "${delay}" != none ]; then
    trap 'slow3 del >/dev/null 2>&1 || true' EXIT
    slow3 add "${delay}"
  fi
  echo "开始：${label}（kafka-3 慢 ${delay}，每秒 2000 条 × ${seconds} 秒；$*）"
  lab producer --topic="${topic}" --prefetch=true --rate=2000 --duration="${seconds}" --size=400 \
    --interval=5 --csv="${csv}" "$@" > "${log}" 2>&1 &
  local pid=$! t=0
  while kill -0 "${pid}" 2>/dev/null; do
    sleep 10
    t=$((t + 10))
    kill -0 "${pid}" 2>/dev/null && echo "  第 ${t} 秒 $(isr "${topic}")"
  done
  wait "${pid}" || true
  if [ "${delay}" != none ]; then
    slow3 del
    trap - EXIT
  fi
  report "${log}" "${csv}"
}

report() {
  local log=$1 csv=$2
  grep -E '^summary|send→ack latency|errors:' "${log}" | perl -pe 's/^summary: /  /; s/^\s+/  /' || true
  python3 - "${csv}" <<'EOF'
import csv, sys
rows = list(csv.DictReader(open(sys.argv[1])))
# the last row is the final dump after flush (in-flight 0); the row before it is the last one under load
r = rows[-2] if len(rows) > 1 else rows[-1]
f = lambda k: float(r[k] or 0)
print(f"  单请求回执 request-latency-avg {f('request-latency-avg'):.1f} ms，在途 requests-in-flight {f('requests-in-flight'):.0f}，"
      f"每请求条数 {f('records-per-request-avg'):.1f}，排队 record-queue-time-avg {f('record-queue-time-avg'):.0f} ms")
last = rows[-1]
print(f"  平均每秒确认 {int(last['acked']) / float(last['elapsed_s']):.0f} 条（共 {last['acked']} 条，用时 {float(last['elapsed_s']):.0f} 秒）")
EOF
}

case "${1:-}" in
  a-0) run a-0 none 15 --acks=0 --enable.idempotence=false ;;
  a-1) run a-1 none 15 --acks=1 --enable.idempotence=false ;;
  a-all) run a-all none 15 --acks=all ;;
  b-1) run b-1 300ms 60 --acks=1 --enable.idempotence=false ;;
  b-all) run b-all 300ms 20 --acks=all ;;
  b-all-256k) run b-all-256k 300ms 20 --acks=all --batch.size=262144 ;;
  d-1) run d-1 30ms 20 --acks=1 --enable.idempotence=false ;;
  d-all) run d-all 30ms 20 --acks=all ;;
  d-all-inf1) run d-all-inf1 30ms 20 --acks=all --max.in.flight.requests.per.connection=1 ;;
  d-all-256k) run d-all-256k 30ms 20 --acks=all --batch.size=262144 ;;
  all)
    for r in a-0 a-1 a-all b-1 b-all b-all-256k d-1 d-all d-all-inf1 d-all-256k; do
      echo "===== ${r}"
      "$0" "${r}"
    done
    ;;
  clean)
    for t in a-0 a-1 a-all b-1 b-all b-all-256k d-1 d-all d-all-inf1 d-all-256k; do
      ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "deep-acks-${t}" >/dev/null 2>&1 || true
    done
    echo "deep-acks-* 已删"
    ;;
  *)
    sed -n '2,19p' "$0"
    exit 2
    ;;
esac
