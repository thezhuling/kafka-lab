#!/usr/bin/env bash
# Guided version of E2.1 + E2.2 + E2.3: a spring-kafka rebalance storm at 1/10 time scale.
# Logs go to target/guided/.
#
#   single node only:
#   experiments/guided/e2-1-poll-storm.sh a-70 | a-80
#                                         b-sleep | b-pause | b-none | b-sleep5 | b-pause5 | c-fix
#                                         s-sleep | s-pause | s-none | s-fix | d-inflow
#                                         e-stop
#                                         k-s-sleep | k-s-none | k-b-sleep5   (KIP-848, group.protocol=consumer)
#                                         all | all-848 | clean
#
# Scenario -> lab (times ÷ 10, everything else as in the original scenario):
#   4 s per record          -> --process-ms=400
#   max.poll.interval 300 s -> 30 s
#   FixedBackOff(5 s, 3)    -> 500 ms, 3 retries
#   2 partitions, 2 instances x concurrency 3, max.poll.records 500 (default),
#   commitSync after every record (MANUAL_IMMEDIATE), session.timeout 45 s, heartbeat 3 s (defaults,
#   not scaled: they only matter in e-stop).
# The backlog is written first (producer, key=seq), then both instances start: like the scenario,
# where a burst had piled up and each poll() returned all of it (up to max.poll.records).
#
#   a-70     70 records per partition: one batch takes 28 s, under the 30 s limit
#   a-80     80 per partition: 32 s, just over (scenario: 77 x 4 s = 308 s)
#   b-sleep  300 per partition, failed commit -> sleep, no poll (spring-kafka 2.8)
#   b-pause  the same, back-off by pause + keep polling (ContainerPausingBackOffHandler, 2.9+)
#   b-none   the same, failed commit not retried (CommitFailedException marked not retryable)
#   c-fix    300 per partition, max.poll.records=50: a batch is 20 s
#   b-sleep5 / b-pause5   the same with a 5 s back-off (longer than the 3 s heartbeat)
#   s-*      staggered start: m2 starts after m1 is already working (the other runs start together)
#   d-inflow b-sleep plus 4 records/s more for 180 s (2/s per partition = 80% of what 400 ms allows)
#   e-stop   E2.3: three 1-member JVMs, a trickle of data; kill -STOP the owner of p0 for 70 s
#   k-*      E2.7: s-sleep, s-none and b-sleep5 again with group.protocol=consumer (KIP-848): the broker
#            assigns, members only heartbeat (session 45 s and heartbeat 5 s are the broker's defaults,
#            close to the classic 45 s / 3 s used here). b-sleep5's start gate still holds everyone back
#            until the same instant, but there is no generation to check.
. "$(dirname "$0")/../lib.sh"
OUT="${OUT:-${LAB}/target/guided/e2-1-poll-storm}"
mkdir -p "${OUT}"

if [ "${KAFKA_CONTAINER}" != bootcamp-kafka ]; then
  echo "这课用单节点：docker stop bootcamp-kafka-1 bootcamp-kafka-2 bootcamp-kafka-3 && docker start bootcamp-kafka bootcamp-kafka-ui" >&2
  exit 1
fi

now_ms() {
  perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'
}

PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do
    [ -n "${p}" ] || continue
    kill -CONT "${p}" 2>/dev/null || true
    kill -TERM "${p}" 2>/dev/null || true
  done
  for p in "${PIDS[@]:-}"; do
    [ -n "${p}" ] && wait "${p}" 2>/dev/null || true
  done
  PIDS=()
}
trap cleanup EXIT

fresh() {
  local topic=$1 group=$2
  ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "${group}" >/dev/null 2>&1 || true
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${topic}" >/dev/null 2>&1 || true
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${topic}" \
        --partitions 2 --replication-factor 1 >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "建不了 topic ${topic}" >&2
  return 1
}

# wait_for <file> <regex> <seconds>
wait_for() {
  local i
  for ((i = 0; i < $3; i++)); do
    grep -qE "$2" "$1" 2>/dev/null && return 0
    sleep 1
  done
  echo "  等了 $3 秒还没看到：$2" >&2
  return 1
}

# Done when the probe's last line shows committed == end on every partition and end > 0.
drained() {
  tail -1 "$1" | python3 -c '
import re, sys
line = sys.stdin.read()
pairs = re.findall(r"p\d+:(-|\d+)/(\d+)", line.split("committed/end=")[-1]) if "committed/end=" in line else []
sys.exit(0 if pairs and all(c == e and int(e) > 0 for c, e in pairs) else 1)'
}

consumer() {
  local name=$1
  shift
  LAB_JAVA_OPTS="-Xms128m -Xmx256m" "${LAB}/bin/lab" consumer --name="${name}" "$@" > "${OUT}/${LABEL}-${name}.log" 2>&1 &
  PIDS+=($!)
}

# storm <label> <records> <cap seconds> [consumer options...]
# STAGGER=1: start m2 only after m1 has begun working (one instance first, the other later).
# Otherwise both start together, and a run whose generation 1 does not hold all 6 members is a
# staggered start by accident: thrown away and run again (up to 3 times).
storm() {
  local attempt
  for attempt in 1 2 3; do
    storm_once "$@"
    if [ -n "${STAGGER:-}" ] || [ -n "${K848:-}" ] || python3 "${LAB}/experiments/guided/e2-1-report.py" "${OUT}" "${LABEL}" --gen1-check; then
      return 0
    fi
    echo "  generation 1 不是 6 个成员一起（起跑错开了），作废重跑（第 ${attempt} 次）"
  done
}

storm_once() {
  LABEL=$1
  local records=$2 cap=$3
  shift 3
  local topic="deep-poll-${LABEL}" group="deep-poll-${LABEL}"
  rm -f "${OUT}/${LABEL}"-*.log
  fresh "${topic}" "${group}"
  local t0
  t0=$(now_ms)
  local common=(--topic="${topic}" --group.id="${group}" --t0="${t0}" --members=3 --process-ms=400
    --max.poll.interval.ms=30000 --backoff-ms=500 --retries=3)
  echo "开始：${LABEL}（先写 ${records} 条到 2 个分区，再起 2 台 × 3 个成员；$*）"
  echo "BURST t0=${t0} at=$(now_ms)" > "${OUT}/${LABEL}-producer.log"
  lab producer --topic="${topic}" --count="${records}" --rate=0 --key=seq --size=200 --interval=60 \
    >> "${OUT}/${LABEL}-producer.log" 2>&1
  "${LAB}/bin/lab" probe --topic="${topic}" --group="${group}" --t0="${t0}" > "${OUT}/${LABEL}-probe.log" 2>&1 &
  PIDS+=($!)
  echo "START t=$(( ($(now_ms) - t0) / 100 ))" | sed -E 's/=([0-9]*)([0-9])$/=\1.\2/' >> "${OUT}/${LABEL}-producer.log"
  local gate=0
  if [ -z "${STAGGER:-}" ]; then
    # broker has group.initial.rebalance.delay.ms=0: whichever JVM joins first forms generation 1 and
    # starts on the backlog before the other arrives. Gate both: join now, fetch only from the same instant.
    gate=$(( $(now_ms) + 8000 ))
    common+=(--start-at="${gate}")
  fi
  consumer m1 "${common[@]}" "$@"
  if [ -n "${STAGGER:-}" ]; then
    wait_for "${OUT}/${LABEL}-m1.log" ' poll +[0-9]+ records' 60
    echo "  m1 已开始处理，再起 m2"
  fi
  consumer m2 "${common[@]}" "$@"
  if (( gate > 0 )); then
    perl -MTime::HiRes=sleep -e "sleep((${gate} - $(now_ms)) / 1000)" 2>/dev/null || true
    echo "  2 台同时开跑（起跑门 8 秒，门开前只入组不取数）"
  fi
  local start inflow=""
  start=$(now_ms)
  if [ -n "${INFLOW:-}" ]; then
    # INFLOW="<records/s> <seconds>": keep writing while the group works through the backlog
    lab producer --topic="${topic}" --rate="${INFLOW% *}" --duration="${INFLOW#* }" --key=seq --size=200 \
      --interval=60 > "${OUT}/${LABEL}-inflow.log" 2>&1 &
    inflow=$!
  fi
  until { [ -z "${inflow}" ] || ! kill -0 "${inflow}" 2>/dev/null; } && drained "${OUT}/${LABEL}-probe.log"; do
    sleep 2
    if (( ($(now_ms) - start) / 1000 >= cap )); then
      echo "  到上限 ${cap} 秒还没消费完，停止"
      break
    fi
  done
  sleep 3
  cleanup
  report
}

e_stop() {
  LABEL=e-stop
  local topic="deep-poll-${LABEL}" group="deep-poll-${LABEL}"
  rm -f "${OUT}/${LABEL}"-*.log
  fresh "${topic}" "${group}"
  local t0
  t0=$(now_ms)
  local common=(--topic="${topic}" --group.id="${group}" --t0="${t0}" --members=1 --process-ms=100
    --max.poll.interval.ms=30000)
  echo "开始：e-stop（3 台 × 1 个成员，每秒 4 条，处理 100 ms/条）"
  consumer s1 "${common[@]}"
  consumer s2 "${common[@]}"
  consumer s3 "${common[@]}"
  "${LAB}/bin/lab" probe --topic="${topic}" --group="${group}" --t0="${t0}" > "${OUT}/${LABEL}-probe.log" 2>&1 &
  PIDS+=($!)
  wait_for "${OUT}/${LABEL}-probe.log" 'state=(Stable|STABLE) +members=3' 60
  lab producer --topic="${topic}" --rate=4 --duration=150 --key=seq --size=200 --interval=60 \
    > "${OUT}/${LABEL}-producer.log" 2>&1 &
  local producer=$!
  sleep 15
  local owner
  owner=$(grep -o 'p0:s[0-9]' "${OUT}/${LABEL}-probe.log" | tail -1 | cut -d: -f2)
  local idx=${owner#s}
  local pid=${PIDS[$((idx - 1))]}
  echo "  第 $(( ($(now_ms) - t0) / 1000 )) 秒 kill -STOP ${owner}（p0 的主人，pid ${pid}）" | tee "${OUT}/${LABEL}-stop.log"
  echo "STOP ${owner} t=$(( ($(now_ms) - t0) / 1000 ))" >> "${OUT}/${LABEL}-stop.log"
  kill -STOP "${pid}"
  sleep 70
  echo "  第 $(( ($(now_ms) - t0) / 1000 )) 秒 kill -CONT ${owner}" | tee -a "${OUT}/${LABEL}-stop.log"
  kill -CONT "${pid}"
  wait "${producer}" || true
  sleep 10
  cleanup
  report
}

report() {
  python3 "${LAB}/experiments/guided/e2-1-report.py" "${OUT}" "${LABEL}"
}

case "${1:-}" in
  a-70) storm a-70 140 120 ;;
  a-80) storm a-80 160 120 ;;
  b-sleep) storm b-sleep 600 420 --backoff=sleep ;;
  b-pause) storm b-pause 600 420 --backoff=pause ;;
  b-none) storm b-none 600 420 --backoff=none ;;
  c-fix) storm c-fix 600 420 --max.poll.records=50 ;;
  b-sleep5) storm b-sleep5 600 420 --backoff=sleep --backoff-ms=5000 ;;
  b-pause5) storm b-pause5 600 420 --backoff=pause --backoff-ms=5000 ;;
  s-sleep) STAGGER=1 storm s-sleep 600 420 --backoff=sleep ;;
  s-pause) STAGGER=1 storm s-pause 600 420 --backoff=pause ;;
  s-none) STAGGER=1 storm s-none 600 420 --backoff=none ;;
  s-fix) STAGGER=1 storm s-fix 600 420 --max.poll.records=50 ;;
  d-inflow) INFLOW="4 180" storm d-inflow 600 420 ;;
  e-stop) e_stop ;;
  k-s-sleep) K848=1 STAGGER=1 storm k-s-sleep 600 420 --backoff=sleep --group.protocol=consumer ;;
  k-s-none) K848=1 STAGGER=1 storm k-s-none 600 420 --backoff=none --group.protocol=consumer ;;
  k-b-sleep5) K848=1 storm k-b-sleep5 600 420 --backoff=sleep --backoff-ms=5000 --group.protocol=consumer ;;
  all-848)
    for r in k-s-sleep k-s-none k-b-sleep5; do
      echo "===== ${r}"
      "$0" "${r}"
    done
    ;;
  all)
    for r in a-70 a-80 b-sleep b-pause b-none b-sleep5 b-pause5 c-fix s-sleep s-pause s-none s-fix d-inflow e-stop; do
      echo "===== ${r}"
      "$0" "${r}"
    done
    ;;
  clean)
    for t in a-70 a-80 b-sleep b-pause b-none b-sleep5 b-pause5 c-fix s-sleep s-pause s-none s-fix d-inflow e-stop \
        k-s-sleep k-s-none k-b-sleep5; do
      ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "deep-poll-${t}" >/dev/null 2>&1 || true
      ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "deep-poll-${t}" >/dev/null 2>&1 || true
    done
    echo "deep-poll-* topic 和组已删"
    ;;
  *)
    sed -n '2,39p' "$0"
    exit 2
    ;;
esac
