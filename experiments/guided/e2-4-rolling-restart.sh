#!/usr/bin/env bash
# Guided version of E2.4: assignor and static membership during a rolling restart, at 1/10 time scale.
# Logs go to target/guided/.
#
#   single node only:
#   experiments/guided/e2-4-rolling-restart.sh d-range | d-coop | s-range
#                                              d-range-busy | d-coop-busy | s-range-busy
#                                              s-long | s-newid | s-clash
#                                              d-overrun | s-overrun
#                                              s-range-362 | s-long-362 | s-overrun-362   (kafka-clients 3.6.2)
#                                              d-range-def | d-coop-def | d-848              (E2.7, lecture 11)
#                                              d-range-busy-def | d-coop-busy-def | d-848-busy | s-848
#                                              all | all-362 | all-e11 | clean
#
# Typical service -> lab (times ÷ 10; heartbeat and session scaled too, unlike E2.1):
#   2 instances x concurrency 2, 6 partitions       -> JVMs a and b, 2 members each (a-1 a-2 b-1 b-2)
#   max.poll.records 200, max.poll.interval 600 s   -> 200, 60 s
#   session.timeout 120 s, heartbeat 3 s            -> 12 s, 300 ms
#   group.instance.id <group>-<host>-<ip>-n         -> --instance-id=a|b (a-1, a-2, b-1, b-2)
#   assignor not set (range)                        -> RangeAssignor (CooperativeStickyAssignor in d-coop*)
#   one record ~1 s (unknown, must be < 3 s)        -> 100 ms
# Restart runs commit after every record; the overrun runs commit once per batch and skip a failed
# commit (batch listener + MANUAL_IMMEDIATE, CommitFailedException not retryable: rely on redelivery).
#
#   steady load: 15 records/s over 6 partitions all along; busy: 2000 per partition written first
#   (every poll returns a full 200-record batch = 20 s), then the same 15/s.
#   rolling restart: baseline 15 s; SIGTERM a, down DOWN s, start a again; wait until the group is
#   Stable with 4 members and a owns partitions again, 15 s more; the same for b; 15 s more.
#
#   s-long   static, a down 20 s (> session 12 s)
#   s-newid  static, a comes back under another instance id (new host name or IP); only a restarts
#   s-clash  static, a third JVM c starts with a's instance ids while a is running; no restart
#   *-overrun backlog, 350 ms per record: a batch is 70 s > interval 60 s; 3 minutes, no restart
#
# E2.7 (lecture 11): KIP-848 (group.protocol=consumer) against classic, both at default heartbeat and
# session: the broker will not let a consumer-protocol group go below group.consumer.min.session.timeout.ms
# 45 s / min heartbeat 5 s, so the classic runs drop the scaled 12 s / 300 ms too (45 s / 3 s defaults).
#   *-def     the classic run of the same name at default session and heartbeat
#   d-848*    dynamic members, server-side assignor (uniform, the default); partition.assignment.strategy,
#             session.timeout.ms and heartbeat.interval.ms cannot be set (ConfigException)
#   s-848     static members (group.instance.id), steady load
. "$(dirname "$0")/../lib.sh"
OUT="${OUT:-${LAB}/target/guided/e2-4-rolling-restart}"
mkdir -p "${OUT}"

if [ "${KAFKA_CONTAINER}" != bootcamp-kafka ]; then
  echo "这课用单节点：docker stop bootcamp-kafka-1 bootcamp-kafka-2 bootcamp-kafka-3 && docker start bootcamp-kafka bootcamp-kafka-ui" >&2
  exit 1
fi

RUNS=(d-range d-coop s-range d-range-busy d-coop-busy s-range-busy s-long s-newid s-clash d-overrun s-overrun)
RUNS_362=(s-range-362 s-long-362 s-overrun-362)
RUNS_E11=(d-range-def d-coop-def d-848 d-range-busy-def d-coop-busy-def d-848-busy s-848)
RANGE=org.apache.kafka.clients.consumer.RangeAssignor
COOP=org.apache.kafka.clients.consumer.CooperativeStickyAssignor

now_ms() {
  perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'
}

rel_t() {
  python3 -c "print(f'{($(now_ms) - ${T0}) / 1000:.1f}')"
}

# macOS bash 3.2: no associative arrays. JVM pids live in PID_<log>, background helpers in BG.
JVMS="a a2 b b2 c"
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

event() {
  echo "EVENT t=$(rel_t) $*" | tee -a "${OUT}/${LABEL}-events.log"
}

fresh() {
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
        --partitions 6 --replication-factor 1 >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "建不了 topic ${TOPIC}" >&2
  return 1
}

# jvm <log name> <member name> [extra consumer options...]: one JVM with 2 members, in the background
jvm() {
  local log=$1 name=$2
  shift 2
  LAB_PROFILE="${CPROFILE:-}" LAB_JAVA_OPTS="-Xms128m -Xmx256m" "${LAB}/bin/lab" consumer --name="${name}" \
    "${COMMON[@]}" "$@" > "${OUT}/${LABEL}-${log}.log" 2>&1 &
  eval "PID_${log}=$!"
}

# stop <log name>: SIGTERM (graceful) and wait for the JVM to exit
stop() {
  local p
  p=$(pid_of "$1")
  kill -TERM "${p}" 2>/dev/null || true
  { wait "${p}"; } 2>/dev/null || true
  eval "PID_$1="
}

probe_ok() { # last probe line: Stable with exactly N members, each owning at least one partition
  # (KIP-848: "Stable" with 4 members can still mean one member holds all 6 partitions; the rest
  # reach the others one heartbeat at a time, ~20 s at start-up)
  local last
  last=$(tail -1 "${OUT}/${LABEL}-probe.log" 2>/dev/null)
  echo "${last}" | grep -qE "state=(Stable|STABLE) +members=$1 " || return 1
  [ "$(echo "${last}" | grep -oE 'owners=\[[^]]*\]' | grep -oE ':[a-z0-9-]+' | sort -u | wc -l | tr -d ' ')" = "$1" ]
}

# settle <log> <seconds>: until the probe shows Stable with 4 members and <log>'s JVM owns partitions
settle() {
  local i
  for ((i = 0; i < $2; i++)); do
    if probe_ok 4 && grep -qE ' assigned .*\(now \[p' "${OUT}/${LABEL}-$1.log" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "  等了 $2 秒组还没稳定（或 $1 没拿到分区）" >&2
  return 0
}

# begin <steady|busy>: fresh topic, backlog if busy, the probe and the 15/s inflow
begin() {
  TOPIC="deep-roll-${LABEL}"
  GROUP="deep-roll-${LABEL}"
  rm -f "${OUT}/${LABEL}"-*.log
  fresh || exit 1
  T0=$(now_ms)
  echo "T0 ${T0}" > "${OUT}/${LABEL}-events.log"
  if [ "$1" = busy ]; then
    lab producer --topic="${TOPIC}" --count=12000 --rate=0 --key=seq --size=200 --interval=60 \
      > "${OUT}/${LABEL}-backlog.log" 2>&1
    event "BACKLOG written: 12000 records"
  fi
  "${LAB}/bin/lab" probe --topic="${TOPIC}" --group="${GROUP}" --t0="${T0}" > "${OUT}/${LABEL}-probe.log" 2>&1 &
  BG="${BG} $!"; disown $!
  # bin/lab directly, not the lab function: a backgrounded function is a subshell, $! would be that
  # subshell and cleanup would leave the producer running (it then re-creates the deleted topic)
  "${LAB}/bin/lab" producer --topic="${TOPIC}" --rate=15 --duration=600 --key=seq --size=200 --interval=60 \
    > "${OUT}/${LABEL}-inflow.log" 2>&1 &
  BG="${BG} $!"; disown $!
  COMMON=(--topic="${TOPIC}" --group.id="${GROUP}" --t0="${T0}" --members=2
    --max.poll.records=200 --max.poll.interval.ms=60000 --start-at=$(( $(now_ms) + 6000 )))
  if [ -z "${DEFAULTS:-}" ]; then
    COMMON+=(--session.timeout.ms=12000 --heartbeat.interval.ms=300)
  fi
  if [ -n "${K848:-}" ]; then
    COMMON+=(--group.protocol=consumer)
  fi
}

# start_both <static: 0|1> [extra options]: a and b, gated so both are in generation 1
start_both() {
  local static=$1
  shift
  if (( static )); then
    jvm a a --instance-id=a "$@"
    jvm b b --instance-id=b "$@"
  else
    jvm a a "$@"
    jvm b b "$@"
  fi
  local i
  for ((i = 0; i < 60; i++)); do
    probe_ok 4 && grep -q ' go ' "${OUT}/${LABEL}-a.log" && break
    sleep 1
  done
  event "STARTED a b"
}

# restart <jvm> <down seconds> <new log> [new options]: graceful stop, down, start again, settle, 15 s
restart() {
  local j=$1 down=$2 log=$3
  shift 3
  event "TERM ${j}"
  stop "${j}"
  event "EXITED ${j}"
  sleep "${down}"
  event "START ${log}"
  jvm "${log}" "${j}" "$@"
  settle "${log}" 120
  event "SETTLED ${log}"
  sleep 15
}

rolling() { # rolling <load> <static> <down> [options for every JVM]
  local load=$1 static=$2 down=$3
  shift 3
  echo "开始：${LABEL}（${load}，$( ((static)) && echo 静态 || echo 动态)成员，停机 ${down} 秒；$*）"
  begin "${load}"
  start_both "${static}" "$@"
  sleep 15
  if (( static )); then
    restart a "${down}" a2 --instance-id=a "$@"
    restart b "${down}" b2 --instance-id=b "$@"
  else
    restart a "${down}" a2 "$@"
    restart b "${down}" b2 "$@"
  fi
  event "END"
  finish
}

s_newid() {
  echo "开始：${LABEL}（静态成员，a 重起后改名 a9-1/a9-2，只重启 a）"
  begin steady
  start_both 1 --process-ms=100 --partition.assignment.strategy="${RANGE}"
  sleep 15
  restart a 3 a2 --instance-id=a9 --process-ms=100 --partition.assignment.strategy="${RANGE}"
  event "END"
  finish
}

s_clash() {
  echo "开始：${LABEL}（静态成员，a 跑着时再起 JVM c，用 a 的名字 a-1/a-2）"
  begin steady
  start_both 1 --process-ms=100 --partition.assignment.strategy="${RANGE}"
  sleep 15
  event "START c (instance ids a-1 a-2)"
  jvm c c --instance-id=a --process-ms=100 --partition.assignment.strategy="${RANGE}"
  sleep 30
  event "END"
  finish
}

overrun() { # overrun <static>
  echo "开始：${LABEL}（积压，每条 350 ms，一批 200 条 = 70 秒 > interval 60 秒，批量提交、失败不重试；3 分钟）"
  begin busy
  local opts=(--partition.assignment.strategy="${RANGE}" --process-ms=350 --commit=batch --backoff=none)
  start_both "$1" "${opts[@]}"
  sleep 180
  event "END"
  finish
}

finish() {
  cleanup
  report
}

report() {
  python3 "${LAB}/experiments/guided/e2-4-report.py" "${OUT}" "${LABEL}"
}

run() {
  LABEL=$1
  case "${LABEL%-362}" in
    d-range) rolling steady 0 3 --process-ms=100 --partition.assignment.strategy="${RANGE}" ;;
    d-coop) rolling steady 0 3 --process-ms=100 --partition.assignment.strategy="${COOP}" ;;
    s-range) rolling steady 1 3 --process-ms=100 --partition.assignment.strategy="${RANGE}" ;;
    d-range-busy) rolling busy 0 3 --process-ms=100 --partition.assignment.strategy="${RANGE}" ;;
    d-coop-busy) rolling busy 0 3 --process-ms=100 --partition.assignment.strategy="${COOP}" ;;
    s-range-busy) rolling busy 1 3 --process-ms=100 --partition.assignment.strategy="${RANGE}" ;;
    s-long) rolling steady 1 20 --process-ms=100 --partition.assignment.strategy="${RANGE}" ;;
    s-newid) s_newid ;;
    s-clash) s_clash ;;
    d-overrun) overrun 0 ;;
    s-overrun) overrun 1 ;;
    d-range-def) DEFAULTS=1 rolling steady 0 3 --process-ms=100 --partition.assignment.strategy="${RANGE}" ;;
    d-coop-def) DEFAULTS=1 rolling steady 0 3 --process-ms=100 --partition.assignment.strategy="${COOP}" ;;
    d-848) DEFAULTS=1 K848=1 rolling steady 0 3 --process-ms=100 ;;
    d-range-busy-def) DEFAULTS=1 rolling busy 0 3 --process-ms=100 --partition.assignment.strategy="${RANGE}" ;;
    d-coop-busy-def) DEFAULTS=1 rolling busy 0 3 --process-ms=100 --partition.assignment.strategy="${COOP}" ;;
    d-848-busy) DEFAULTS=1 K848=1 rolling busy 0 3 --process-ms=100 ;;
    s-848) DEFAULTS=1 K848=1 rolling steady 1 3 --process-ms=100 ;;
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
  all-e11)
    for r in "${RUNS_E11[@]}"; do
      echo "===== ${r}"
      "$0" "${r}"
    done
    ;;
  all-362)
    for r in "${RUNS_362[@]}"; do
      echo "===== ${r}"
      "$0" "${r}"
    done
    ;;
  *-362) # after all-362: the glob would swallow it
    CPROFILE=prod-fidelity
    LAB_PROFILE=prod-fidelity "${LAB}/bin/lab" consumer --help >/dev/null 2>&1 || true # build first
    run "$1" || { sed -n '2,43p' "$0"; exit 2; }
    ;;
  clean)
    for t in "${RUNS[@]}" "${RUNS_362[@]}" "${RUNS_E11[@]}"; do
      ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "deep-roll-${t}" >/dev/null 2>&1 || true
      ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "deep-roll-${t}" >/dev/null 2>&1 || true
    done
    echo "deep-roll-* topic 和组已删"
    ;;
  *)
    "${LAB}/bin/lab" consumer --help >/dev/null 2>&1 || true
    run "${1:-}" || { sed -n '2,43p' "$0"; exit 2; }
    ;;
esac
