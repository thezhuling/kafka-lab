#!/usr/bin/env bash
# Guided version of E1.4: compression works on whole batches, not on single records.
# Logs go to target/guided/.
#
#   experiments/guided/e1-4-compression.sh <run> | clean
#
#   A  records per batch decide the ratio  a-l0 | a-l50 | a-l1000
#   B  batch.size before or after compression  b-none | b-zstd | b-zstd-old
#   C  level and CPU  c-none | c-gzip | c-zstd-1 | c-zstd-3 | c-zstd-9 | c-old-zstd-9
#   D  topic-level codec  d-recompress
#
# Every run gets its own one-partition topic deep-codec-<run>, recreated each time. Runs ending in
# -old use kafka-clients 3.6.2 (LAB_PROFILE=prod-fidelity), the older client generation.
# Payloads are synthetic route JSON (PayloadGenerator): ratios show direction, not real-world values.
. "$(dirname "$0")/../lib.sh"
OUT="${OUT:-${LAB}/target/guided/e1-4-compression}"
mkdir -p "${OUT}"

fresh_topic() {
  local topic=$1
  shift
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${topic}" >/dev/null 2>&1 || true
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${topic}" --partitions 1 "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "建不了 topic ${topic}" >&2
  return 1
}

# Each batch on disk: records, bytes, codec. Uncompressed bytes = records × average payload, so the
# ratio is "how many times smaller" (record headers and the 61-byte batch header are ignored).
batches() {
  local topic=$1 payload=$2
  ktool kafka-dump-log.sh --files "${LOG_DIR}/${topic}-0/00000000000000000000.log" 2>/dev/null |
    perl -ne 'print "$1 $2 $3 $4\n" if /count: (\d+).*?CreateTime: (\d+).*? size: (\d+).*?compresscodec: (\w+)/' |
    P="${payload}" perl -ane '
      my $p = $ENV{P};
      my ($n, $t, $size, $codec) = @F;
      push @rows, [$n, $size, $codec, $t];
      END {
        my @c = sort { $a <=> $b } map { $_->[0] } @rows;
        my @s = sort { $a <=> $b } map { $_->[1] } @rows;
        my @r = sort { $a <=> $b } map { $_->[0] * $p / $_->[1] } @rows;
        my %codecs; $codecs{$_->[2]}++ for @rows;
        my $mid = int(@rows / 2);
        printf "  %d 个箱子，codec：%s\n", scalar @rows, join(", ", map { "$_ ×$codecs{$_}" } sort keys %codecs);
        printf "  每箱条数：中位 %d（%d~%d）\n", $c[$mid], $c[0], $c[-1];
        printf "  每箱磁盘字节：中位 %d（%d~%d）\n", $s[$mid], $s[0], $s[-1];
        printf "  压缩比（压缩前 ÷ 磁盘上）：中位 %.1f 倍（%.1f~%.1f）\n", $r[$mid], $r[0], $r[-1];
        my $k = @rows < 6 ? scalar @rows : 6;
        printf "  前 %d 个箱子（条数/磁盘字节）：%s\n", $k, join("  ", map { "$rows[$_][0]/$rows[$_][1]" } 0 .. $k - 1);
        $k = @rows < 20 ? scalar @rows : 20;
        printf "  前 %d 个箱子的条数：%s\n", $k, join(" ", map { $rows[$_][0] } 0 .. $k - 1);
        # Timeline: every 20th box, time since the first box (CreateTime = newest record in the box).
        if (@rows > 60) {
          printf "  时间线（第几箱 +秒：条数）：%s\n", join("  ", map { sprintf "%d +%.1f:%d", $_ + 1, ($rows[$_][3] - $rows[0][3]) / 1000, $rows[$_][0] } grep { $_ % 20 == 0 } 0 .. ($#rows < 240 ? $#rows : 240));
        }
      }'
}

run() {
  local label=$1 profile=$2
  shift 2
  local topic="deep-codec-${label}"
  local log="${OUT}/${label}.log"
  echo "开始：${label}（${profile:-4.2.1}；$*）"
  LAB_PROFILE="${profile}" lab producer --topic="${topic}" --interval=600 --prefetch=true "$@" > "${log}" 2>&1 || true
  echo
  local payload
  payload=$(perl -ne 'print $1 if /payload≈(\d+) B/' "${log}")
  perl -ne '
    print "kafka-clients $1\n" if /Kafka version: (\S+)/;
    print "启动日志：$1\n" if /((?:INFO|WARN) ProducerConfig - .*(?:not used|known config).*)/;
    print "启动日志：$1\n" if /^\s*(compression\.\S+ = .*)/;
    print "总条数 $1，确认 $2，失败 $3\n" if /^summary: sent=(\d+) acked=(\d+) failed=(\d+)/;
    print "从 send() 到确认：平均 $1 ms，中位 $2 ms\n" if /send→ack latency: mean ([\d.]+), p50 ([\d.]+)/;
    print "线程 CPU：send() 调用线程 $1 ms，发送线程 $2 ms\n" if /^thread cpu: send\(\) caller (\d+) ms, \S+ (\d+) ms/;
    print "错误：$1\n" if /^\s*errors: (?!none)(.*)/;' "${log}"
  echo "单条约 ${payload} 字节。磁盘上的箱子（kafka-dump-log）："
  batches "${topic}" "${payload}"
}

KB=1024
MB=$((KB * KB))
# A and D: 200 records/s, ~1.8 KB each, boxes big enough that only linger.ms decides when they leave.
A="--size=1800 --rate=200 --duration=20 --batch.size=${MB} --compression.type=zstd"
# B: small boxes, fast enough to fill them.
B="--size=1800 --rate=2000 --duration=10 --batch.size=$((16 * KB)) --linger.ms=1000"
# C: enough records for CPU to show; ~200 records per box, below the payload pool (4096) so no box
# holds the same payload twice.
C="--size=1800 --rate=2000 --duration=20 --batch.size=${MB} --linger.ms=100"

case "${1:-}" in
  a-l0)      fresh_topic deep-codec-a-l0;      run a-l0 ""    ${A} --linger.ms=0 ;;
  a-l50)     fresh_topic deep-codec-a-l50;     run a-l50 ""   ${A} --linger.ms=50 ;;
  a-l1000)   fresh_topic deep-codec-a-l1000;   run a-l1000 "" ${A} --linger.ms=1000 ;;
  b-none)    fresh_topic deep-codec-b-none;    run b-none ""  ${B} ;;
  b-zstd)    fresh_topic deep-codec-b-zstd;    run b-zstd ""  ${B} --compression.type=zstd ;;
  b-zstd-old) fresh_topic deep-codec-b-zstd-old; run b-zstd-old prod-fidelity ${B} --compression.type=zstd ;;
  c-none)    fresh_topic deep-codec-c-none;    run c-none ""  ${C} ;;
  c-gzip)    fresh_topic deep-codec-c-gzip;    run c-gzip ""  ${C} --compression.type=gzip ;;
  c-zstd-1)  fresh_topic deep-codec-c-zstd-1;  run c-zstd-1 "" ${C} --compression.type=zstd --compression.zstd.level=1 ;;
  c-zstd-3)  fresh_topic deep-codec-c-zstd-3;  run c-zstd-3 "" ${C} --compression.type=zstd ;;
  c-zstd-9)  fresh_topic deep-codec-c-zstd-9;  run c-zstd-9 "" ${C} --compression.type=zstd --compression.zstd.level=9 ;;
  c-old-zstd-9)
    fresh_topic deep-codec-c-old-zstd-9
    run c-old-zstd-9 prod-fidelity ${C} --compression.type=zstd --raw=compression.zstd.level=9 ;;
  d-recompress)
    fresh_topic deep-codec-d-recompress --config compression.type=gzip
    run d-recompress "" ${A} --linger.ms=1000 ;;
  clean)
    for t in a-l0 a-l50 a-l1000 b-none b-zstd b-zstd-old c-none c-gzip c-zstd-1 c-zstd-3 c-zstd-9 c-old-zstd-9 d-recompress; do
      ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "deep-codec-${t}" || true
    done
    rm -rf "${OUT}" ;;
  *)
    sed -n '4,11p' "$0" >&2; exit 2 ;;
esac
