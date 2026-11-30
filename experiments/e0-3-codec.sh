#!/usr/bin/env bash
# E0.3 Compression is a property of each record batch, not of the topic: batches with different
# codecs sit side by side in one segment file, and consumers decode each batch by its own header.
. "$(dirname "$0")/lib.sh"
T=lab-codec
FILE="${LOG_DIR}/${T}-0/00000000000000000000.log"

# SKIP_PRODUCE=1 re-analyses what is already on disk.
if [ -z "${SKIP_PRODUCE:-}" ]; then
  for codec in none gzip snappy lz4 zstd; do
    printf '%-7s ' "${codec}"
    lab producer --topic="${T}" --count=400 --rate=0 --linger.ms=100 --compression.type="${codec}" \
      --interval=600 2>/dev/null | grep -E "^summary" || true
  done
fi

section "first batches as kafka-dump-log prints them (shallow: one line per batch)"
# (|| true: grep -m stops reading early, and with pipefail the broken pipe would end the script)
ktool kafka-dump-log.sh --files "${FILE}" | grep -m 3 baseOffset | cut -c1-330 || true

# Per-codec averages over the batches with from <= baseOffset < to (the last `tail` of each codec).
batch_stats() {
  ktool kafka-dump-log.sh --files "${FILE}" | awk -v from="$1" -v to="$2" -v tail="$3" '
    /baseOffset/ {
      for (i = 1; i <= NF; i++) {
        if ($i == "baseOffset:") b = $(i + 1)
        if ($i == "count:") c = $(i + 1)
        if ($i == "size:") s = $(i + 1)
        if ($i == "compresscodec:") k = $(i + 1)
      }
      if (b + 0 >= from + 0 && b + 0 < to + 0) { n[k]++; C[k, n[k]] = c; S[k, n[k]] = s }
    }
    END {
      printf "  %-7s %8s %14s %14s %14s\n", "codec", "batches", "records/batch", "bytes/batch", "bytes/record"
      for (k in n) {
        first = n[k] > tail ? n[k] - tail + 1 : 1; m = 0; rc = 0; by = 0
        for (j = first; j <= n[k]; j++) { m++; rc += C[k, j]; by += S[k, j] }
        printf "  %-7s %8d %14.1f %14.0f %14.0f\n", k, m, rc / m, by / m, by / rc
      }
    }' | sort -k1,1
}

warm_from=$(ktool kafka-get-offsets.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}" --time -1 | cut -d: -f3)
[ -n "${SKIP_PRODUCE:-}" ] && warm_from=${WARM_FROM:-${warm_from}}

section "cold: per codec, from the batch headers on disk"
batch_stats 0 "${warm_from}" 1000000
echo "  (uncompressed record value ≈ 1860 B)"
echo "  Every codec packs the same 8 records. A batch is full when its *estimated* compressed size"
echo "  reaches batch.size, and the estimate starts at ratio 1.0 in a new JVM; it improves by only"
echo "  0.005 per closed batch (CompressionRatioEstimator). These runs appended all 400 records"
echo "  before the first batch closed, so the estimate never moved."

section "warm: 15 s at 3400/s per codec, long enough for the estimator to converge"
if [ -z "${SKIP_PRODUCE:-}" ]; then
  for codec in gzip zstd; do
    printf '%-7s ' "${codec}"
    lab producer --topic="${T}" --duration=15 --rate=3400 --linger.ms=100 --compression.type="${codec}" \
      --interval=600 2>/dev/null | grep -E "^summary" || true
  done
fi
echo "  last 200 batches of each codec, from offset ${warm_from} on:"
batch_stats "${warm_from}" 1000000000 200
