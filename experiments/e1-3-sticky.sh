#!/usr/bin/env bash
# E1.3 The built-in (KIP-794 sticky) partitioner, key = null: how long does a producer stay on one
# partition? BuiltInPartitioner switches after batch.size bytes, but only once every batch queued
# for that partition is full (otherwise it waits, up to a hard cap of 2 x batch.size).
#   - batches that drain on linger.ms leave the queue empty right after each drain
#     → expect a switch at the first drain after batch.size bytes: ≈ 1 x batch.size;
#   - batches that fill faster than they drain always leave an open batch behind
#     → expect the 2 x batch.size cap.
# Run length is counted in records; bytes per run = records x record size.
. "$(dirname "$0")/lib.sh"

run() {
  local label=$1 size=$2 rate=$3 duration=$4
  shift 4
  printf '  %-34s ' "${label}"
  lab producer --size="${size}" --rate="${rate}" --duration="${duration}" --linger.ms=50 \
    --interval=600 "$@" 2>/dev/null | grep -A1 "partition runs" | tr -s ' ' | tr '\n' ' ' |
    sed 's/partition runs: //; s/records per partition: /\n      per partition: /'
  echo
}

section "6 MB/s (3400 x 1.8 KB/s), linger.ms=50 — a busy single instance"
run "batch.size=16KB  record 1.8KB" 1800 3400 20 --batch.size=16384
run "batch.size=256KB record 1.8KB" 1800 3400 20 --batch.size=262144
run "batch.size=256KB record 18KB (same B/s)" 18000 340 20 --batch.size=262144
run "batch.size=1MB   record 1.8KB" 1800 3400 20 --batch.size=1048576
# lab-bigbatch: the start-up burst makes one batch > 1 MB, and on lab-producer that triggers the
# E1.2b failure, which would distort the runs.
run "batch.size=64MB  record 1.8KB" 1800 3400 75 --batch.size=67108864 --buffer.memory=268435456 \
  --topic=lab-bigbatch

section "unthrottled: appends outpace drains"
run "batch.size=16KB  rate=max" 1800 0 5 --batch.size=16384
run "batch.size=256KB rate=max" 1800 0 5 --batch.size=262144
