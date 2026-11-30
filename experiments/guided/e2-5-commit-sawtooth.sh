#!/usr/bin/env bash
# Guided version of E2.5: the committed-offset sawtooth, at 1/10 time scale.
# Logs go to target/guided/.
#
#   single node only:
#   experiments/guided/e2-5-commit-sawtooth.sh a-batch | a-auto | a-tick | b-12p | b-4m | c-tick | c-auto
#                                              all | clean
#
# Flink job -> lab (times ÷ 10, rate not scaled):
#   offsets committed only when a checkpoint completes, every 180 s  -> --commit=tick:18000, a wall-clock
#                                                                       tick shared by every member
#   high-rate topic, lag alert on raw LAG                           -> 1000 records/s of ~1 KB, peak ~18k
# The consumer does no work per record (--process-ms=0), so it always keeps up: whatever LAG the tools
# show above a few hundred is offsets read but not yet committed.
#
#   every run: one-off topic, probe CSV every 500 ms, consumers join first, then 1000/s for 110 s
#   (20 s warm-up, 90 s measured = 5 ticks). Consumers log their positions every 200 ms (--quiet).
#   a-batch  6 partitions, 1 member, commitSync after every poll batch
#   a-auto   6 partitions, 1 member, enable.auto.commit (auto.commit.interval.ms default 5000)
#   a-tick   6 partitions, 1 member, tick 18 s
#   b-12p    12 partitions, 1 member, tick 18 s
#   b-4m     6 partitions, 2 JVMs x 2 members, tick 18 s
#   c-tick   as a-tick, session.timeout.ms 6000; kill -9 the JVM 1 s before a tick (>= 40 s in),
#            start a new one 6 s later; producer runs 130 s
#   c-auto   as a-auto, same session; kill -9 at 45 s, new JVM 6 s later
. "$(dirname "$0")/../lib.sh"
OUT="${OUT:-${LAB}/target/guided/e2-5-commit-sawtooth}"
mkdir -p "${OUT}"

if [ "${KAFKA_CONTAINER}" != bootcamp-kafka ]; then
  echo "这课用单节点：docker stop bootcamp-kafka-1 bootcamp-kafka-2 bootcamp-kafka-3 && docker start bootcamp-kafka bootcamp-kafka-ui" >&2
  exit 1
fi

RUNS=(a-batch a-auto a-tick b-12p b-4m c-tick c-auto)
TICK=18000

now_ms() {
  perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'
}

# macOS bash 3.2: no associative arrays. JVM pids live in PID_<log>, background helpers in BG.
JVMS="c1 c2 x1 x2"
BG=""
pid_of() {
  eval "echo \${PID_$1:-}"
}
cleanup() {
  local p j
  for j in ${JVMS}; do
    p=$(pid_of "${j}")
    [ -n "${p}" ] && kill -TERM "${p}" 2>/dev/null || true
  done
  for p in ${BG}; do
    kill -TERM "${p}" 2>/dev/null || true
  done
  for j in ${JVMS}; do
    p=$(pid_of "${j}")
    [ -n "${p}" ] && { wait "${p}"; } 2>/dev/null || true
    eval "PID_${j}="
  done
  for p in ${BG}; do
    { wait "${p}"; } 2>/dev/null || true
  done
  BG=""
}
trap cleanup EXIT

event() { # event <what>: epoch ms and t, to <label>-events.log
  local e
  e=$(now_ms)
  echo "EVENT epoch=${e} t=$(python3 -c "print(f'{(${e} - ${T0}) / 1000:.1f}')") $*" | tee -a "${OUT}/${LABEL}-events.log"
}

fresh() { # fresh <partitions>
  ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "${GROUP}" >/dev/null 2>&1 || true
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${TOPIC}" >/dev/null 2>&1 || true
  # deletion is asynchronous; creating too early fails, and the producer then auto-creates the topic
  # with the broker default (3 partitions here)
  for _ in $(seq 60); do
    ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list 2>/dev/null | grep -qx "${TOPIC}" || break
    sleep 1
  done
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${TOPIC}" \
        --partitions "$1" --replication-factor 1 >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "建不了 topic ${TOPIC}" >&2
  return 1
}

# jvm <log name> <members> [extra consumer options...]: one consumer JVM in the background.
# bin/lab directly (it execs java), so $! is the java pid and kill -9 hits the JVM itself
jvm() {
  local log=$1 members=$2
  shift 2
  LAB_JAVA_OPTS="-Xms128m -Xmx256m" "${LAB}/bin/lab" consumer --name="${log}" --members="${members}" \
    "${COMMON[@]}" "$@" > "${OUT}/${LABEL}-${log}.log" 2>&1 &
  eval "PID_${log}=$!"
}

# wait_owned <n>: until the probe CSV's last row shows a Stable group with n members (max 60 s)
wait_owned() {
  local i
  for ((i = 0; i < 120; i++)); do
    tail -1 "${OUT}/${LABEL}-probe.csv" 2>/dev/null | grep -qE "^[0-9]+,[0-9.]+,(Stable|STABLE),$1," && return 0
    sleep 0.5
  done
  echo "  60 秒内组没稳定到 $1 个成员" >&2
}

begin() { # begin <partitions>
  TOPIC="deep-saw-${LABEL}"
  GROUP="deep-saw-${LABEL}"
  rm -f "${OUT}/${LABEL}"-*
  fresh "$1" || exit 1
  T0=$(now_ms)
  echo "T0 ${T0}" > "${OUT}/${LABEL}-events.log"
  "${LAB}/bin/lab" probe --topic="${TOPIC}" --group="${GROUP}" --t0="${T0}" --interval=500 \
    --csv="${OUT}/${LABEL}-probe.csv" > "${OUT}/${LABEL}-probe.log" 2>&1 &
  BG="${BG} $!"
  COMMON=(--topic="${TOPIC}" --group.id="${GROUP}" --t0="${T0}" --quiet=true --pos-ms=200)
}

produce() { # produce <seconds>: 1000/s, ~1 KB, sticky partitioner
  "${LAB}/bin/lab" producer --topic="${TOPIC}" --rate=1000 --duration="$1" --size=1000 --key=none --interval=30 \
    > "${OUT}/${LABEL}-producer.log" 2>&1 &
  PRODUCER=$!
  BG="${BG} ${PRODUCER}"
  event "PRODUCE 1000/s for $1 s"
}

steady() { # steady <partitions> <JVMs> <members per JVM> <commit>
  echo "开始：${LABEL}（$1 分区，$2 个 JVM × $3 成员，提交 $4）"
  begin "$1"
  jvm c1 "$3" --commit="$4"
  [ "$2" -ge 2 ] && jvm x1 "$3" --commit="$4"
  wait_owned $(( $2 * $3 ))
  event "OWNED"
  produce 110
  sleep 20
  event "MEASURE"
  wait "${PRODUCER}" 2>/dev/null || true
  event "END"
  finish
}

crash() { # crash <commit> <kill: tick | seconds>
  echo "开始：${LABEL}（6 分区，1 成员，提交 $1，session 6 s；kill -9 后 6 s 重起）"
  begin 6
  COMMON+=(--session.timeout.ms=6000 --heartbeat.interval.ms=2000)
  jvm c1 1 --commit="$1"
  wait_owned 1
  event "OWNED"
  produce 130
  local start
  start=$(now_ms)
  sleep 20
  event "MEASURE"
  if [ "$2" = tick ]; then
    # first moment >= 40 s after the producer started that is 1 s before a tick
    local target=$(( start + 40000 ))
    target=$(( (target / TICK + 1) * TICK - 1000 ))
    [ $(( target - start )) -lt 40000 ] && target=$(( target + TICK ))
    sleep "$(python3 -c "print(max(0, (${target} - $(now_ms)) / 1000))")"
  else
    sleep "$(python3 -c "print(max(0, (${start} + $2 * 1000 - $(now_ms)) / 1000))")"
  fi
  kill -9 "$(pid_of c1)"
  event "KILL c1"
  { wait "$(pid_of c1)"; } 2>/dev/null || true
  PID_c1=
  sleep 6
  event "START c2"
  jvm c2 1 --commit="$1"
  wait "${PRODUCER}" 2>/dev/null || true
  event "END"
  finish
}

finish() {
  cleanup
  python3 "${LAB}/experiments/guided/e2-5-report.py" "${OUT}" "${LABEL}" || echo "  报告失败（日志还在 ${OUT}）"
}

run() {
  LABEL=$1
  case "${LABEL}" in
    a-batch) steady 6 1 1 batch ;;
    a-auto) steady 6 1 1 auto ;;
    a-tick) steady 6 1 1 "tick:${TICK}" ;;
    b-12p) steady 12 1 1 "tick:${TICK}" ;;
    b-4m) steady 6 2 2 "tick:${TICK}" ;;
    c-tick) crash "tick:${TICK}" tick ;;
    c-auto) crash auto 45 ;;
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
      ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "deep-saw-${t}" >/dev/null 2>&1 || true
      ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "deep-saw-${t}" >/dev/null 2>&1 || true
    done
    echo "deep-saw-* topic 和组已删"
    ;;
  *)
    "${LAB}/bin/lab" consumer --help >/dev/null 2>&1 || true # build once, before JVMs start in parallel
    run "${1:-}" || { sed -n '2,28p' "$0"; exit 2; }
    ;;
esac
