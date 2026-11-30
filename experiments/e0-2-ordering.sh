#!/usr/bin/env bash
# E0.2 Order is per partition. A key pins records to one partition; no key lets the sticky
# partitioner pick, and small unkeyed traffic all lands in one partition.
. "$(dirname "$0")/lib.sh"
T=lab-basics

per_partition() {
  ktool kafka-get-offsets.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}" --time -1 | sort
}

section "keyed: 20 records, keys k0..k3 round-robin, value = send sequence"
for i in $(seq 1 20); do echo "k$((i % 4)):seq-${i}"; done |
  ktool kafka-console-producer.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}" \
    --reader-property parse.key=true --reader-property key.separator=:

section "read back (partition, offset, key, value) — grouped by partition, not in send order"
ktool kafka-console-consumer.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}" --from-beginning \
  --max-messages 20 --timeout-ms 10000 \
  --formatter-property print.partition=true --formatter-property print.offset=true \
  --formatter-property print.key=true 2>/dev/null | sed 's/^/  /'

section "unkeyed: 300 small records; end offset per partition before and after"
before=$(per_partition)
seq 1 300 | sed 's/^/unkeyed-/' |
  ktool kafka-console-producer.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}"
after=$(per_partition)
join -t: -j1 <(echo "${before}" | sed 's/^[^:]*://' ) <(echo "${after}" | sed 's/^[^:]*://') |
  awk -F: '{ printf "  partition %s: +%d\n", $1, $3 - $2 }'
