#!/usr/bin/env bash
# E0.4 What a consumer group's committed offsets are, what LAG means, and how to move them.
. "$(dirname "$0")/lib.sh"
T=lab-basics
G="lab-e04-$(date +%H%M%S)"

describe() {
  ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --describe --group "${G}" 2>/dev/null |
    awk 'NF { printf "  %-10s %-10s %-9s %-15s %-14s %s\n", $1, $2, $3, $4, $5, $6 }'
}

section "topic end offsets"
ktool kafka-get-offsets.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}" --time -1 | sed 's/^/  /'

section "consume 50 records as group ${G}; the console consumer commits when it exits"
ktool kafka-console-consumer.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}" --group "${G}" \
  --from-beginning --max-messages 50 --timeout-ms 10000 >/dev/null 2>&1 || true

section "describe: CURRENT-OFFSET (committed) / LOG-END-OFFSET / LAG"
describe
echo "  -> consumed 50, but how much was committed?"

section "reset to earliest: --dry-run shows, --execute does (group must have no active members)"
ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --reset-offsets --group "${G}" \
  --topic "${T}" --to-earliest --dry-run 2>/dev/null | sed 's/^/  /'
ktool kafka-consumer-groups.sh --bootstrap-server "${BOOTSTRAP}" --reset-offsets --group "${G}" \
  --topic "${T}" --to-earliest --execute >/dev/null 2>&1
describe

section "the commits themselves are records in __consumer_offsets (key = group, topic, partition)"
# (awk NR == 1 rather than head -1: head closes the pipe early, and under pipefail the
# writer's broken pipe would end the script)
ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --describe --topic __consumer_offsets 2>/dev/null |
  awk 'NR == 1' | cut -c1-200
# The 4.3 formatter prints JSON records back to back without newlines; split them first
# (perl, because macOS sed does not turn \n into a newline).
{ ktool kafka-console-consumer.sh --bootstrap-server "${BOOTSTRAP}" --topic __consumer_offsets \
  --formatter org.apache.kafka.tools.consumer.OffsetsMessageFormatter --from-beginning \
  --timeout-ms 8000 2>/dev/null || true; echo; } | perl -pe 's/\}\{"key"/}\n{"key"/g' |
  grep "\"${G}\"" | tail -6 | cut -c1-230 | sed 's/^/  /' || true
echo "  (one commit record per partition per commit; compaction keeps only the latest per key)"
