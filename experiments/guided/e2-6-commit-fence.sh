#!/usr/bin/env bash
# Guided version of E2.6: why CommitFailedException is not retried. A member that lost its partition
# commits late (refused?), then "just retries" after rejoining: does that move the new owner's bookmark?
# Logs go to target/guided/.
#
#   single node only:
#   experiments/guided/e2-6-commit-fence.sh f-classic | r-classic | f-848 | r-848 | all | clean
#
# One partition, 600 records written first (200 B), no inflow afterwards, then:
#   A (JVM a, client z-1): 200 ms per record, max.poll.records 200 -> a batch takes 40 s;
#      max.poll.interval.ms 15 s; commits once per batch (a batch listener with MANUAL_IMMEDIATE).
#   B (JVM b, client b-1): started once A is working; 5 ms per record, max.poll.records 50, commits
#      once per batch too. Sorts before z-1, so range keeps p0 on B when A comes back (848: sticky).
#   At 15 s (848: up to one 5 s heartbeat later) A leaves; B gets p0, handles all 600 in ~3.5 s, commits 600 and goes
#   idle (a quiet partition: no new records, so B never commits again). At 40 s A finishes and commits
#   its batch (offset 200): refused?
#   f-*  the failed commit is dropped (CommitFailedException not retryable: rely on redelivery).
#   r-*  --recommit=blind: A keeps the offsets and sends them again after every poll() until accepted.
#   Trigger: r-* A's recommit accepted (or, if never, the same as f-*), f-* half a second
#   after the failed commit. 3 s later (does the bookmark stay where A put it?) kill -9 B. A, the only member left, takes p0 over from the
#   committed offset: replay = B's last handled offset + 1 - A's start offset.
#   classic: session.timeout 6 s, heartbeat 2 s. 848 (group.protocol=consumer): the broker's 45 s / 5 s
#   (a group cannot go below group.consumer.min.session.timeout.ms), so A takes over ~45 s after the kill.
. "$(dirname "$0")/../lib.sh"
OUT="${OUT:-${LAB}/target/guided/e2-6-commit-fence}"
mkdir -p "${OUT}"

if [ "${KAFKA_CONTAINER}" != bootcamp-kafka ]; then
  echo "这课用单节点：docker stop bootcamp-kafka-1 bootcamp-kafka-2 bootcamp-kafka-3 && docker start bootcamp-kafka bootcamp-kafka-ui" >&2
  exit 1
fi

RUNS=(f-classic r-classic f-848 r-848)

now_ms() {
  perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'
}

rel_t() {
  python3 -c "print(f'{($(now_ms) - ${T0}) / 1000:.1f}')"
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

event() {
  echo "EVENT t=$(rel_t) $*" | tee -a "${OUT}/${LABEL}-events.log"
}

fresh() {
  ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "${GROUP}" >/dev/null 2>&1 || true
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${TOPIC}" >/dev/null 2>&1 || true
  for _ in $(seq 60); do
    ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list 2>/dev/null | grep -qx "${TOPIC}" || break
    sleep 1
  done
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${TOPIC}" \
        --partitions 1 --replication-factor 1 >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "建不了 topic ${TOPIC}" >&2
  return 1
}

# wait_for <file> <regex> <seconds> [after line N]: 0 when a line matching regex shows up
wait_for() {
  local i
  for ((i = 0; i < $3 * 5; i++)); do
    tail -n +"${4:-1}" "$1" 2>/dev/null | grep -qE "$2" && return 0
    perl -MTime::HiRes=sleep -e 'sleep 0.2'
  done
  return 1
}

# consumer <log> <name> [options]: one JVM, one member, in the background; its pid in PID_<log>
consumer() {
  local log=$1 name=$2
  shift 2
  LAB_JAVA_OPTS="-Xms128m -Xmx256m" "${LAB}/bin/lab" consumer --name="${name}" "${COMMON[@]}" "$@" \
    > "${OUT}/${LABEL}-${log}.log" 2>&1 &
  PIDS+=($!)
  eval "PID_${log}=$!"
}

fence() { # fence <classic|848> <none|blind>
  local proto=$1 recommit=$2
  TOPIC="deep-fence-${LABEL}"
  GROUP="deep-fence-${LABEL}"
  rm -f "${OUT}/${LABEL}"-*.log
  fresh || exit 1
  T0=$(now_ms)
  echo "T0 ${T0}" > "${OUT}/${LABEL}-events.log"
  echo "开始：${LABEL}（${proto}，提交失败后 $([ "${recommit}" = blind ] && echo '盲目重提' || echo '丢掉')）"
  lab producer --topic="${TOPIC}" --count=600 --rate=0 --key=seq --size=200 --interval=60 \
    > "${OUT}/${LABEL}-backlog.log" 2>&1
  event "BACKLOG 600"
  "${LAB}/bin/lab" probe --topic="${TOPIC}" --group="${GROUP}" --t0="${T0}" --interval=200 \
    > "${OUT}/${LABEL}-probe.log" 2>&1 &
  PIDS+=($!)
  COMMON=(--topic="${TOPIC}" --group.id="${GROUP}" --t0="${T0}" --members=1 --max.poll.interval.ms=15000)
  if [ "${proto}" = 848 ]; then
    COMMON+=(--group.protocol=consumer)
  else
    COMMON+=(--session.timeout.ms=6000 --heartbeat.interval.ms=2000)
  fi
  consumer a z --process-ms=200 --max.poll.records=200 --commit=batch --backoff=none --recommit="${recommit}"
  wait_for "${OUT}/${LABEL}-a.log" ' poll +200 records' 60 || { echo "  A 没开始处理" >&2; cleanup; return 1; }
  event "A WORKING"
  consumer b b --process-ms=5 --max.poll.records=50 --commit=batch --backoff=none
  event "START B"
  if ! wait_for "${OUT}/${LABEL}-a.log" ' commit +(FAIL|ok)' 80; then
    event "A NO COMMIT in 80 s"
  elif grep -qE ' commit +ok' "${OUT}/${LABEL}-a.log"; then
    event "A COMMIT OK (not refused)"
  else
    event "A COMMIT FAILED"
  fi
  # A rejoins right after the failed commit (0.1-0.5 s in the rehearsals): r-* waits for the recommit
  # to go through, f-* (and an r-* whose recommit never does) just waits the same half second
  if [ "${recommit}" = blind ] && wait_for "${OUT}/${LABEL}-a.log" ' recommit +ok' 40; then
    event "A RECOMMIT OK"
  else
    perl -MTime::HiRes=sleep -e 'sleep 0.5'
    event "A FAILED + 0.5 s (no recommit accepted)"
  fi
  sleep 3
  local last
  last=$(grep -oE ' done +p0@[0-9]+' "${OUT}/${LABEL}-b.log" | tail -1 | grep -oE '[0-9]+$')
  kill -9 "${PID_b}" 2>/dev/null || true
  event "KILL B last-done=${last:-none} committed-now=$(tail -1 "${OUT}/${LABEL}-probe.log" | sed -nE 's#.*committed/end=\[p0:([-0-9]+)/.*#\1#p')"
  local n
  n=$(wc -l < "${OUT}/${LABEL}-a.log")
  if wait_for "${OUT}/${LABEL}-a.log" '^[^ ]+ t= *[0-9.]+ [a-z0-9-]+ +start-pos ' 90 "$((n + 1))"; then
    event "A TOOK OVER"
  else
    event "A DID NOT TAKE OVER in 90 s"
  fi
  sleep 3
  event "END"
  cleanup
  python3 "${LAB}/experiments/guided/e2-6-report.py" "${OUT}" "${LABEL}"
}

run() {
  LABEL=$1
  case "${LABEL}" in
    f-classic) fence classic none ;;
    r-classic) fence classic blind ;;
    f-848) fence 848 none ;;
    r-848) fence 848 blind ;;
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
      ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "deep-fence-${t}" >/dev/null 2>&1 || true
      ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "deep-fence-${t}" >/dev/null 2>&1 || true
    done
    echo "deep-fence-* topic 和组已删"
    ;;
  *)
    "${LAB}/bin/lab" consumer --help >/dev/null 2>&1 || true
    run "${1:-}" || { sed -n '2,28p' "$0"; exit 2; }
    ;;
esac
