#!/usr/bin/env bash
# E0.1 Segments roll by size, and time-based retention deletes whole closed segments.
# Topic lab-retention: segment.bytes=1 MB, retention.ms=60 s (bin/lab topics).
# The compose file sets log.retention.check.interval.ms=30 s so this takes ~3 min, not ~6.
. "$(dirname "$0")/lib.sh"
T=lab-retention

offsets() {
  printf 'earliest %s   latest %s\n' \
    "$(ktool kafka-get-offsets.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}" --time -2)" \
    "$(ktool kafka-get-offsets.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}" --time -1)"
}
segments() {
  kexec ls -l "${LOG_DIR}/${T}-0/" | awk 'NR > 1 { printf "  %10s  %s\n", $5, $9 }'
}

section "produce 3500 x 1000 B (~3.5 MB) into ${T}"
ktool kafka-producer-perf-test.sh --topic "${T}" --num-records 3500 --record-size 1000 \
  --throughput -1 --command-property bootstrap.servers="${BOOTSTRAP}" | tail -1
section "segment files right after producing (name = base offset of the segment)"
segments
offsets

section "waiting for retention: 60 s after the newest record of a segment + up to 30 s check interval"
earliest() {
  ktool kafka-get-offsets.sh --bootstrap-server "${BOOTSTRAP}" --topic "${T}" --time -2 | cut -d: -f3
}
first=$(earliest)
start=${SECONDS}
until [ "$(earliest)" != "${first}" ]; do
  [ $((SECONDS - start)) -gt 300 ] && { echo "no deletion after 300 s"; exit 1; }
  sleep 5
done
echo "log start offset moved after $((SECONDS - start)) s"
offsets
section "segment files now: deleted segments are renamed *.deleted first"
segments

section "waiting for file.delete.delay.ms (60 s) to remove the renamed files"
start=${SECONDS}
while kexec ls "${LOG_DIR}/${T}-0/" | grep -q '\.deleted$'; do
  [ $((SECONDS - start)) -gt 180 ] && break
  sleep 5
done
echo "after $((SECONDS - start)) s:"
segments

section "the active segment expires too"
echo "  Once every record is past retention.ms, the active segment goes as well: the broker first"
echo "  rolls an empty segment named after the log end offset, then deletes the old one, so the"
echo "  partition ends up empty with log start offset = log end offset. Retention is per segment"
echo "  (whole files, judged by their newest record), never per record."
echo "  Also visible above: the active segment's .index/.timeindex are preallocated at"
echo "  segment.index.bytes (10 MB) and trimmed when the segment rolls."

section "segment.bytes has a floor of 1 MB in Kafka 4.x"
ktool kafka-configs.sh --bootstrap-server "${BOOTSTRAP}" --alter --entity-type topics \
  --entity-name "${T}" --add-config segment.bytes=524288 2>&1 | grep -vE "^\s*at " | head -2 || true
