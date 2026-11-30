#!/usr/bin/env bash
# Guided version of E1.6: records bigger than batch.size, and records bigger than the size limits.
# Logs go to target/guided/.
#
#   experiments/guided/e1-6-large-records.sh small | packed | alone | alone-slow | too-big | client-raised | both-raised | zstd-default | zstd | clean
#
# Every run gets its own one-partition topic deep-large-<run>, recreated each time, so the batches
# kafka-dump-log prints belong to that run only. Compression stays at the default (none) except in zstd-default and zstd.
. "$(dirname "$0")/../lib.sh"
OUT="${OUT:-${LAB}/target/guided/e1-6-large-records}"
mkdir -p "${OUT}"

fresh_topic() {
  local topic=$1
  shift
  ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "${topic}" >/dev/null 2>&1 || true
  # Deletion is asynchronous; retry the create until the old topic is gone.
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --create --topic "${topic}" --partitions 1 "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "建不了 topic ${topic}" >&2
  return 1
}

# Each batch on disk: how many records it holds and how many bytes it takes.
batches() {
  local topic=$1
  ktool kafka-dump-log.sh --files "${LOG_DIR}/${topic}-0/00000000000000000000.log" 2>/dev/null |
    perl -ne 'print "$1 $2\n" if /count: (\d+).*? size: (\d+)/' |
    perl -ane '$n{$F[0]}++; $lo{$F[0]} = $F[1] if !defined $lo{$F[0]} || $F[1] < $lo{$F[0]}; $hi{$F[0]} = $F[1] if !defined $hi{$F[0]} || $F[1] > $hi{$F[0]};
      END { printf "  %4d 个箱子：每箱 %d 条，%d~%d 字节\n", $n{$_}, $_, $lo{$_}, $hi{$_} for sort { $a <=> $b } keys %n }'
}

run() {
  local label=$1
  shift
  local topic="deep-large-${label}"
  local log="${OUT}/${label}.log"
  echo "开始：${label}（$*）"
  lab producer --topic="${topic}" --interval=600 "$@" > "${log}" 2>&1 || true
  echo
  sed -n '/^summary/,$p' "${log}" | perl -ne '
    print "总条数 $1，确认 $2，回调里失败 $3，send() 直接抛出 $4，耗时 $5 秒\n"
      if /^summary: sent=(\d+) acked=(\d+) failed=(\d+) thrown=(\d+) in ([\d.]+) s/;
    print "send() 调用本身：最长 $1 ms\n" if /send\(\) call: max ([\d.]+) ms/;
    print "从 send() 到确认：平均 $1 ms，中位 $2 ms，最长 $4 ms\n"
      if /send→ack latency: mean ([\d.]+), p50 ([\d.]+), p99 ([\d.]+), max ([\d.]+) ms/ && $4 > 0;
    print "从 send() 到失败回调：平均 $1 ms，最长 $2 ms\n" if /send→failure latency: mean ([\d.]+), p50 [\d.]+, max ([\d.]+) ms/;
    print "错误：$1\n" if /^\s*errors: (.*)/;
    print "  第一条 $1 的内容：$2\n" if /^\s*first (\S+): (.*)/;'
  echo "磁盘上的箱子（kafka-dump-log）："
  batches "${topic}"
}

KB=1024
case "${1:-}" in
  small)
    fresh_topic deep-large-small
    run small --batch.size=$((256 * KB)) --linger.ms=1000 --size=1800 --rate=20 --duration=10 ;;
  packed)
    fresh_topic deep-large-packed
    run packed --batch.size=$((256 * KB)) --linger.ms=1000 --size=95000 --rate=20 --duration=10 ;;
  alone)
    fresh_topic deep-large-alone
    run alone --batch.size=$((16 * KB)) --linger.ms=1000 --size=95000 --rate=20 --duration=10 ;;
  alone-slow)
    fresh_topic deep-large-alone-slow
    run alone-slow --batch.size=$((16 * KB)) --linger.ms=1000 --size=95000 --rate=2 --duration=10 ;;
  too-big)
    fresh_topic deep-large-too-big
    run too-big --size=2000000 --count=5 ;;
  client-raised)
    fresh_topic deep-large-client-raised
    run client-raised --size=2000000 --count=5 --max.request.size=$((5 * KB * KB)) ;;
  both-raised)
    fresh_topic deep-large-both-raised --config max.message.bytes=$((5 * KB * KB))
    run both-raised --size=2000000 --count=5 --max.request.size=$((5 * KB * KB)) ;;
  zstd-default)
    fresh_topic deep-large-zstd-default
    run zstd-default --size=2000000 --count=5 --compression.type=zstd ;;
  zstd)
    fresh_topic deep-large-zstd
    run zstd --size=2000000 --count=5 --max.request.size=$((5 * KB * KB)) --compression.type=zstd ;;
  clean)
    for t in small packed alone alone-slow too-big client-raised both-raised zstd-default zstd; do
      ktool kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --delete --if-exists --topic "deep-large-${t}" || true
    done
    rm -rf "${OUT}" ;;
  *)
    echo "用法：$0 small|packed|alone|alone-slow|too-big|client-raised|both-raised|zstd-default|zstd|clean" >&2; exit 2 ;;
esac
