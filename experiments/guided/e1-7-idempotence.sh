#!/usr/bin/env bash
# Guided version of E1.7: retries, duplicates, order, and what idempotence does about them.
# Logs go to target/guided/.
#
#   single node:  experiments/guided/e1-7-idempotence.sh a-off | a-on | b-off | b-on | c | d-off | d-on | clean
#   3-node:       experiments/guided/e1-7-idempotence.sh e-off5 | e-off1 | e-on | clean
#
# Every run gets its own one-partition topic deep-idem-<run>, recreated each time. Every record carries
# its send index in header "seq"; bin/lab check reads the topic back and counts duplicates, records out
# of send order and missing ones.
#
# Fault injection (both undone on exit, Ctrl-C included):
#   b, d   every packet the broker sends is 400 ms late for a few seconds (netem). The broker still
#          writes each request at once; only the answer is late. request.timeout.ms is 300 ms here
#          (production default 30 s) so the client gives up on the answer quickly and retries.
#   e      3-node cluster, kafka-3 stopped (ISR = 1,2), and the topic's min.insync.replicas flipped
#          between 3 (reject: not enough replicas) and 2 (accept) every 150 ms.
. "$(dirname "$0")/../lib.sh"
OUT="${OUT:-${LAB}/target/guided/e1-7-idempotence}"
mkdir -p "${OUT}"

fresh_topic() {
  local topic=$1
  shift
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${topic}" >/dev/null 2>&1 || true
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${topic}" "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "建不了 topic ${topic}" >&2
  return 1
}

now() {
  perl -MTime::HiRes=time -MPOSIX=strftime -e '$t = time; printf "%s.%03d", strftime("%H:%M:%S", localtime $t), ($t - int $t) * 1000'
}

# Producer summary, the retry WARNs by error code, and the read-back check.
report() {
  local topic=$1 log=$2
  perl -ne '
    print "发送 $1 条，确认 $2，回调里失败 $3，耗时 $4 秒\n" if /^summary: sent=(\d+) acked=(\d+) failed=(\d+) thrown=\d+ in ([\d.]+) s/;
    print "回调里的错误：$1\n" if /^\s*errors: (\{.*)/;
    print "  第一条 $1 的内容：$2\n" if /^\s*first (\S+): (.*)/;' "${log}"
  echo "重试 WARN（WARN Sender … Error: XXX），按错误码数："
  grep "WARN Sender" "${log}" | perl -ne 'print "$1\n" if /Error: ([A-Z_]+)/' | sort | uniq -c | sed 's/^/  /' || true
  if ! grep -q 'WARN Sender' "${log}"; then
    echo "  （没有）"
  fi
  echo "读回来核对（bin/lab check）："
  lab check --topic="${topic}" 2>/dev/null | grep -E '^check|^  (dup|ooo)' | perl -pe '
    s/^check (\S+): (\d+) records on disk, (\d+) distinct seq, duplicates (\d+), out of order (\d+), missing (\d+) of (\d+)/  磁盘上 $2 条，不同编号 $3 个；重复 $4，乱序 $5，缺 $6（应有 $7）/;
    s/^  dup  /    重复例子：/; s/^  ooo  /    乱序例子：/'
}

# A: producerId and sequence numbers of each batch on disk.
pidseq() {
  local topic=$1
  ktool kafka-dump-log.sh --files "${LOG_DIR}/${topic}-0/00000000000000000000.log" 2>/dev/null |
    perl -ne 'printf "  offset %3d~%3d  %2d 条  producerId %6s  epoch %2s  baseSequence %3s ~ lastSequence %3s\n", $1, $2, $3, $6, $7, $4, $5
      if /baseOffset: (\d+) lastOffset: (\d+) count: (\d+) baseSequence: (-?\d+) lastSequence: (-?\d+) producerId: (-?\d+) producerEpoch: (-?\d+)/'
}

run_a() {
  local idem=$1 label=$2
  local topic="deep-idem-${label}"
  fresh_topic "${topic}" --partitions 1
  for n in 1 2; do
    echo "开始：${label} 第 ${n} 个生产者进程（enable.idempotence=${idem}，30 条，每秒 100 条）"
    lab producer --topic="${topic}" --prefetch=true --stamp=true --count=30 --rate=100 --size=200 --interval=60 \
      --enable.idempotence="${idem}" > "${OUT}/${label}-${n}.log" 2>&1 || true
  done
  echo "磁盘上的箱子（kafka-dump-log）："
  pidseq "${topic}"
}

# B and D: the broker's answers are 400 ms late from second 5 for <window> seconds.
run_delay() {
  local label=$1 window=$2
  shift 2
  local topic="deep-idem-${label}"
  local log="${OUT}/${label}.log"
  fresh_topic "${topic}" --partitions 1
  trap 'netem del root >/dev/null 2>&1 || true' EXIT
  echo "开始：${label}（$*）"
  (
    sleep 5
    echo "$(now) 开始：broker 回包加 400 ms"
    netem add root netem delay 400ms
    sleep "${window}"
    netem del root
    echo "$(now) 结束：恢复正常"
  ) > "${OUT}/${label}.inject" 2>&1 &
  lab producer --topic="${topic}" --prefetch=true --stamp=true --rate=1000 --duration=12 --size=200 --interval=60 \
    --request.timeout.ms=300 "$@" > "${log}" 2>&1 || true
  wait
  trap - EXIT
  sed 's/^/  /' "${OUT}/${label}.inject"
  report "${topic}" "${log}"
}

# C: does the client keep idempotence on, turn it off, or refuse to start?
run_c() {
  local cfg profile name
  for profile in "" prod-fidelity; do
    name=${profile:+3.6.2}
    for cfg in "--acks=1" "--acks=1 --enable.idempotence=true" "--retries=0" "--max.in.flight.requests.per.connection=6"; do
      echo "== ${name:-4.2.1}：${cfg}"
      # shellcheck disable=SC2086
      LAB_PROFILE="${profile}" lab producer --topic=deep-idem-c --count=3 --rate=10 --size=200 --interval=60 ${cfg} 2>&1 |
        grep -E 'Idempotence will be disabled|ConfigException|^\s+enable\.idempotence =|^\s+acks =|^summary' |
        perl -pe 's/^\S+ \[main\] //; s/^\s+/  /; s/^(summary: sent=\d+ acked=\d+).*/  $1/' || true
    done
  done
}

# E: 3-node cluster only.
run_e() {
  local label=$1
  shift
  local topic="deep-idem-${label}"
  local log="${OUT}/${label}.log"
  if [ "${KAFKA_CONTAINER}" != bootcamp-kafka-1 ]; then
    echo "E 组要 3 节点集群，先切过去（入门第 7 课「命令与材料」里的「切到 3 节点集群」）。" >&2
    exit 1
  fi
  fresh_topic "${topic}" --replica-assignment 1:2:3
  trap 'docker start bootcamp-kafka-3 >/dev/null 2>&1 || true' EXIT
  docker stop bootcamp-kafka-3 >/dev/null
  sleep 3
  echo "开始：${label}（$*）"
  echo "  $(ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --describe --topic "${topic}" | grep -o 'Leader: .*Isr: [0-9,]*')"
  lab flip --topic="${topic}" --values=3,2 --period-ms=150 --delay=3 --duration=14 > "${OUT}/${label}.flip" 2>&1 &
  lab producer --topic="${topic}" --prefetch=true --stamp=true --rate=2000 --duration=20 --size=200 --interval=60 \
    --linger.ms=0 --request.timeout.ms=300 "$@" > "${log}" 2>&1 || true
  wait
  docker start bootcamp-kafka-3 >/dev/null
  trap - EXIT
  echo "  min.insync.replicas 在 3 和 2 之间切了 $(grep -c 'min.insync.replicas=' "${OUT}/${label}.flip" || true) 次"
  report "${topic}" "${log}"
}

case "${1:-}" in
  a-off) run_a false a-off ;;
  a-on) run_a true a-on ;;
  b-off) run_delay b-off 2 --enable.idempotence=false ;;
  b-on) run_delay b-on 2 --enable.idempotence=true ;;
  c) run_c ;;
  d-off) run_delay d-off 3 --enable.idempotence=false --delivery.timeout.ms=1000 ;;
  d-on) run_delay d-on 3 --enable.idempotence=true --delivery.timeout.ms=1000 ;;
  e-off5) run_e e-off5 --enable.idempotence=false --max.in.flight.requests.per.connection=5 ;;
  e-off1) run_e e-off1 --enable.idempotence=false --max.in.flight.requests.per.connection=1 ;;
  e-on) run_e e-on --enable.idempotence=true --max.in.flight.requests.per.connection=5 ;;
  clean)
    for t in a-off a-on b-off b-on c d-off d-on e-off5 e-off1 e-on; do
      ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "deep-idem-${t}" >/dev/null 2>&1 || true
    done
    echo "deep-idem-* 已删"
    ;;
  *)
    sed -n '2,8p' "$0"
    exit 2
    ;;
esac
