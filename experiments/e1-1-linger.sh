#!/usr/bin/env bash
# E1.1 linger.ms against synchronous and asynchronous sending.
#   sync  = send().get() per record: every record waits out linger.ms on its own
#           (e.g. two sync sends per message x linger 2000 ms = 4 s per message).
#   async = callback, fixed rate: linger.ms is paid once per batch and the batch grows instead.
. "$(dirname "$0")/lib.sh"
CSV="${DATA}/e1-1.csv"
rm -f "${CSV}"

section "client defaults (from the ProducerConfig startup log)"
for profile in "" prod-fidelity; do
  LAB_PROFILE="${profile}" lab producer --count=1 --rate=0 --interval=600 2>&1 |
    grep -E "Kafka version:|^[[:space:]]+(linger\.ms|batch\.size|acks|enable\.idempotence|max\.in\.flight\.requests\.per\.connection|partitioner\.adaptive\.partitioning\.enable) =" |
    sed -E 's/^.*Kafka version:/  kafka-clients/; s/^[[:space:]]+/    /' || true
done

section "sync: send().get() per record"
for linger in 0 5 50 2000; do
  count=$(( linger >= 2000 ? 5 : linger >= 50 ? 40 : 400 ))
  printf '  linger.ms=%-5s count=%-4s ' "${linger}" "${count}"
  lab producer --mode=sync --count="${count}" --rate=0 --linger.ms="${linger}" --interval=600 \
    --csv="${CSV}" --label="sync-linger${linger}" 2>/dev/null | grep -E "send→ack" | sed 's/^ *//' || true
done

# A batch leaves the accumulator when it is full, when linger.ms expires, or when the sender is
# draining its node anyway: drain() takes the first batch of every partition led by a node that
# has any ready batch, full or not. So linger.ms is an upper bound, and what a batch actually
# waits is min(linger.ms, time to fill batch.size, time until a neighbour on the same broker is
# ready). Here every partition is on the one broker.
async() {
  local label=$1
  shift
  printf '  %-36s ' "${label}"
  lab producer --duration=15 --interval=600 --csv="${CSV}" --label="${label}" "$@" 2>/dev/null |
    grep -E "^[0-9:]{8} " | tail -1 | grep -oE "queue-time [^|]*" | tr -d '\n' || true
  echo
}

section "async, 3400/s, batch.size=16 KB (default): batches fill in ~2.5 ms — linger hardly matters"
for linger in 0 5 50 2000; do
  async "async-3400-16KB-linger${linger}" --rate=3400 --linger.ms="${linger}"
done

section "async, 3400/s, batch.size=1 MB: nothing fills within 50 ms — now linger is paid"
for linger in 5 50 2000; do
  async "async-3400-1MB-linger${linger}" --rate=3400 --batch.size=1048576 --linger.ms="${linger}"
done

section "async, 200/s, batch.size=16 KB: a batch needs ~40 ms to fill, so a linger beyond that is never paid"
for linger in 5 50 2000; do
  async "async-200-16KB-linger${linger}" --rate=200 --linger.ms="${linger}"
done
