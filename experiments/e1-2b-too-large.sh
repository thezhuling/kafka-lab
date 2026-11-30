#!/usr/bin/env bash
# E1.2b batch.size above the broker's message size limit.
#
# batch.size is only a cap on how big a batch may grow. Normally linger.ms closes a batch long
# before it (3400 x 1.86 KB/s x 50 ms ≈ 315 KB). But while the sender cannot drain — the first
# send's metadata wait, a GC pause, a slow broker — the open batch keeps absorbing records, and
# with batch.size=64 MB nothing stops it at the broker's message.max.bytes (1 MB by default).
# The broker answers MESSAGE_TOO_LARGE; the client splits the batch and retries.
#
# No fault injection here: the only stall is the producer's own start-up (~180 ms metadata wait,
# during which the fixed-rate schedule falls behind and then catches up in a burst).
. "$(dirname "$0")/lib.sh"

run() {
  local label=$1
  shift
  local log="${DATA}/e1-2b-${label}.log"
  section "${label}"
  # `env` so an empty LAB_PROFILE is simply the main line.
  env "$@" "${LAB}/bin/lab" producer --duration=30 --rate=3400 --interval=10 --linger.ms=50 \
    --buffer.memory=134217728 --max.block.ms=10000 ${EXTRA:-} > "${log}" 2>&1 || true
  grep -E "Kafka version" "${log}" | sed -E 's/.*Kafka version: /  kafka-clients /'
  grep -E "^[[:space:]]+enable\.idempotence =" "${log}" | sed -E 's/^[[:space:]]+/  /'
  echo "  producer warnings (counts):"
  grep -E "WARN|ERROR" "${log}" | grep -oE "Error: [A-Z_]+|splitting and retrying|retrying" |
    sort | uniq -c | sed 's/^/    /' || true
  [ -z "$(grep -E "WARN|ERROR" "${log}" || true)" ] && echo "    none"
  sed -n '/^summary/,$p' "${log}" | grep -vE "records per partition" | sed 's/^/  /'
}

EXTRA="--batch.size=67108864" run 64MB-4.2.1-idempotent LAB_PROFILE=
EXTRA="--batch.size=67108864 --enable.idempotence=false" run 64MB-4.2.1-not-idempotent LAB_PROFILE=
EXTRA="--batch.size=67108864" run 64MB-3.6.2-idempotent LAB_PROFILE=prod-fidelity
EXTRA="--batch.size=67108864 --enable.idempotence=false" run 64MB-3.6.2-not-idempotent LAB_PROFILE=prod-fidelity
EXTRA="--batch.size=262144" run 256KB-4.2.1-idempotent LAB_PROFILE=
