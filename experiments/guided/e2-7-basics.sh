#!/usr/bin/env bash
# Guided version of E2.7 basics: what changes when a consumer uses group.protocol=consumer (KIP-848).
# Output goes to
# target/guided/e2-7-basics/ (one file per step) and a summary on stdout.
#
#   single node only:  experiments/guided/e2-7-basics.sh | clean
#
#   1. configs the new protocol refuses: session.timeout.ms, heartbeat.interval.ms,
#      partition.assignment.strategy -> the consumer does not start (ConfigException)?
#   2. per-group override of the session / heartbeat below the broker minimum (45 s / 5 s)?
#   3. two groups on the same 6-partition topic, 2 members each, 30 s: one classic (range), one consumer
#      protocol. kafka-consumer-groups.sh --describe --state / --members --verbose for both;
#      which client log lines each protocol writes (JoinGroup/SyncGroup vs heartbeat state machine).
#   4. a third member joins each group: who stops (classic eager: everyone revokes; 848: only the
#      partitions that move), and how long until it owns partitions.
#   5. the broker log during the run: anything about the classic protocol (KIP-1274 deprecation)?
. "$(dirname "$0")/../lib.sh"
set +e  # a step that fails (a refused config, no matching log line) is a result, not a reason to stop
OUT="${OUT:-${LAB}/target/guided/e2-7-basics}"
mkdir -p "${OUT}"
TOPIC=deep-848-basics
G_CLASSIC=deep-848-basics-classic
G_CONSUMER=deep-848-basics-consumer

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
    [ -n "${p}" ] && kill -TERM "${p}" 2>/dev/null || true
  done
  for p in "${PIDS[@]:-}"; do
    [ -n "${p}" ] && { wait "${p}"; } 2>/dev/null || true
  done
  PIDS=()
}
trap cleanup EXIT

if [ "${1:-}" = clean ]; then
  for g in "${G_CLASSIC}" "${G_CONSUMER}"; do
    ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "${g}" >/dev/null 2>&1 || true
  done
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${TOPIC}" >/dev/null 2>&1 || true
  echo "deep-848-basics topic 和组已删"
  exit 0
fi

"${LAB}/bin/lab" consumer --help >/dev/null 2>&1 || true
rm -f "${OUT}"/*.txt "${OUT}"/*.log
since=$(date -u '+%Y-%m-%dT%H:%M:%SZ')

echo "== 1. 新协议不收的三个配置"
for kv in session.timeout.ms=12000 heartbeat.interval.ms=1000 \
    partition.assignment.strategy=org.apache.kafka.clients.consumer.RangeAssignor; do
  LAB_JAVA_OPTS="-Xms64m -Xmx128m" "${LAB}/bin/lab" consumer --topic="${TOPIC}" --group.id=deep-848-basics-bad \
    --group.protocol=consumer --"${kv}" > "${OUT}/1-${kv%%=*}.txt" 2>&1 &
  pid=$!
  sleep 8
  if kill -0 "${pid}" 2>/dev/null; then
    kill -TERM "${pid}"; wait "${pid}" 2>/dev/null
    echo "  --${kv}: 起来了（没被拒）"
  else
    wait "${pid}" 2>/dev/null
    echo "  --${kv}: $(grep -m1 -oE '(ConfigException|IllegalArgumentException|KafkaException).*' "${OUT}/1-${kv%%=*}.txt" | cut -c1-200)"
  fi
done

echo "== 2. 按组把 session / heartbeat 调到 broker 下限以下"
for kv in consumer.session.timeout.ms=12000 consumer.heartbeat.interval.ms=1000 consumer.session.timeout.ms=50000; do
  r=$(ktool kafka-configs.sh --bootstrap-server "${BOOTSTRAP}" --entity-type groups --entity-name deep-848-basics-cfg \
    --alter --add-config "${kv}" 2>&1 | grep -m1 -E 'InvalidConfigurationException|Completed' | sed -E 's/.*(InvalidConfigurationException|Completed)/\1/')
  echo "  ${kv}: ${r}"
done
ktool kafka-configs.sh --bootstrap-server "${BOOTSTRAP}" --entity-type groups --entity-name deep-848-basics-cfg \
  --alter --delete-config consumer.session.timeout.ms >/dev/null 2>&1 || true
echo "  broker 端相关默认值："
docker logs bootcamp-kafka 2>&1 | grep -E '^\s*group\.(consumer\.(session|min\.session|max\.session|heartbeat|min\.heartbeat|assignors|migration)[a-z.]*|coordinator\.rebalance\.protocols) =' \
  | sort -u | sed 's/^\s*/    /'

echo "== 3. 两个组：classic（range）和 consumer 协议，各 2 个成员"
ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "${G_CLASSIC}" >/dev/null 2>&1 || true
ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --delete --group "${G_CONSUMER}" >/dev/null 2>&1 || true
ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${TOPIC}" >/dev/null 2>&1 || true
for _ in $(seq 30); do
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list 2>/dev/null | grep -qx "${TOPIC}" || break
  sleep 1
done
ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${TOPIC}" --partitions 6 --replication-factor 1 >/dev/null
T0=$(now_ms)
"${LAB}/bin/lab" producer --topic="${TOPIC}" --rate=30 --duration=150 --key=seq --size=200 --interval=60 \
  > "${OUT}/producer.log" 2>&1 &
PIDS+=($!)
for g in classic consumer; do
  grp=$([ "${g}" = classic ] && echo "${G_CLASSIC}" || echo "${G_CONSUMER}")
  "${LAB}/bin/lab" probe --topic="${TOPIC}" --group="${grp}" --t0="${T0}" --interval=500 > "${OUT}/probe-${g}.log" 2>&1 &
  PIDS+=($!)
done
common=(--topic="${TOPIC}" --t0="${T0}" --members=2 --process-ms=20 --quiet=true --pos-ms=5000)
LAB_JAVA_OPTS="-Xms128m -Xmx256m" "${LAB}/bin/lab" consumer --name=c "${common[@]}" --group.id="${G_CLASSIC}" \
  --partition.assignment.strategy=org.apache.kafka.clients.consumer.RangeAssignor > "${OUT}/classic.log" 2>&1 &
PIDS+=($!)
LAB_JAVA_OPTS="-Xms128m -Xmx256m" "${LAB}/bin/lab" consumer --name=k "${common[@]}" --group.id="${G_CONSUMER}" \
  --group.protocol=consumer > "${OUT}/consumer.log" 2>&1 &
PIDS+=($!)
sleep 30
for g in "${G_CLASSIC}" "${G_CONSUMER}"; do
  echo "  --describe --state ${g}："
  ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --describe --group "${g}" --state 2>&1 \
    | tee "${OUT}/3-state-${g}.txt" | sed 's/^/    /'
  ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --describe --group "${g}" --members --verbose \
    > "${OUT}/3-members-${g}.txt" 2>&1
  echo "  --members --verbose ${g}："
  sed 's/^/    /' "${OUT}/3-members-${g}.txt"
done

echo "== 4. 各加第 3 个成员（第 $(( ($(now_ms) - T0) / 1000 )) 秒）"
echo "JOIN3 t=$(( ($(now_ms) - T0) / 1000 ))" > "${OUT}/events.txt"
LAB_JAVA_OPTS="-Xms128m -Xmx256m" "${LAB}/bin/lab" consumer --name=c3 "${common[@]}" --members=1 --group.id="${G_CLASSIC}" \
  --partition.assignment.strategy=org.apache.kafka.clients.consumer.RangeAssignor > "${OUT}/classic-3.log" 2>&1 &
PIDS+=($!)
LAB_JAVA_OPTS="-Xms128m -Xmx256m" "${LAB}/bin/lab" consumer --name=k3 "${common[@]}" --members=1 --group.id="${G_CONSUMER}" \
  --group.protocol=consumer > "${OUT}/consumer-3.log" 2>&1 &
PIDS+=($!)
sleep 30
cleanup

echo "== 客户端日志里每种协议写了什么（INFO 行按类型计数）"
for g in classic consumer; do
  echo "  ${g}："
  cat "${OUT}/${g}.log" "${OUT}/${g}-3.log" | grep -E 'INFO|WARN' | grep -vE ' (pos|start-pos) ' \
    | sed -E 's/.*\] (INFO|WARN) ([A-Za-z]+) - \[[^]]*\] /\1 \2: /' \
    | sed -E 's/[A-Za-z0-9_-]{22}/<id>/g; s/epoch [0-9-]+/epoch N/g; s/generation(Id=| )[0-9]+/generation N/g; s/[0-9]{2,}/N/g' \
    | cut -c1-140 | sort | uniq -c | sort -rn | head -14 | sed 's/^/    /'
done

echo "== 加第 3 个成员前后：谁 revoked、谁 assigned（成员日志）"
for g in classic consumer; do
  echo "  ${g}："
  cat "${OUT}/${g}.log" "${OUT}/${g}-3.log" | grep -E ' (assigned|revoked|lost) ' | sort | cut -c1-120 | sed 's/^/    /'
done
python3 - "${OUT}" <<'EOF'
import re, sys
out = sys.argv[1]
join = int(open(f"{out}/events.txt").read().split("t=")[1])
for g in ("classic", "consumer"):
    rows = []
    for l in open(f"{out}/probe-{g}.log", errors="replace"):
        if m := re.search(r"t= *([\d.]+) probe +state=(\S+) +members=(\d+) +owners=(\[[^\]]*\])(.*committed/end=\[[^\]]*\])?(.*)$", l):
            rows.append((float(m.group(1)), m.group(2), m.group(3), m.group(4), m.group(6).strip()))
    print(f"  {g} 组（探针每 0.5 秒，只列变化；第 {join} 秒加第 3 个成员）：")
    prev = None
    for t, st, n, own, extra in rows:
        if (st, n, own, extra) != prev:
            print(f"    {t:6.1f}s  {st:<12} {n} 人  {own}  {extra}")
            prev = (st, n, own, extra)
EOF

echo "== 5. broker 日志里提到 classic 协议的（从 ${since} 起）"
docker logs --since "${since}" bootcamp-kafka 2>&1 | grep -iE 'classic|deprecat' | grep -v "${G_CLASSIC}" | grep -viE '^\s*group\.' \
  | cut -c1-260 | sort | uniq -c | sort -rn | head -10 | sed 's/^/  /'
echo "  （没有输出 = 没打）"
