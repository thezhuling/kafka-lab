#!/usr/bin/env bash
# Three rehearsal rounds for lecture 11 (E2.6 commit fence, E2.7 KIP-848, E2.8 fetch).
# Per round, three chains run side by side: e2-6 (4 runs) + e2-7 basics, the 848 storm (3 runs), the
# rolling restarts (7 runs). Rounds run one after another. E2.8 runs last, alone (its latency and
# request counts are sensitive to other load), three rounds back to back.
# ROUNDS picks the main rounds, FETCH_ROUNDS the E2.8 rounds (default: same as ROUNDS).
# Summaries: notes/data/e11-<part>-rehearsal-r<N>.txt; member logs: target/guided/e11-r<N>/<part>/.
#   nohup caffeinate -is experiments/guided/e11-rehearse.sh > target/guided/e11-rehearse.out 2>&1 &
set -uo pipefail
LAB="$(cd "$(dirname "$0")/../.." && pwd)"
G="${LAB}/experiments/guided"
"${LAB}/bin/lab" consumer --help >/dev/null 2>&1 # build once before JVMs start side by side
for r in ${ROUNDS:-1 2 3}; do
  echo "round ${r} start $(date '+%F %T')"
  base="${LAB}/target/guided/e11-r${r}"
  (
    out="${LAB}/notes/data/e11-fence-rehearsal-r${r}.txt"
    echo "round ${r} $(date '+%F %T')" > "${out}"
    OUT="${base}/fence" "${G}/e2-6-commit-fence.sh" all >> "${out}" 2>&1
    out="${LAB}/notes/data/e11-basics-rehearsal-r${r}.txt"
    echo "round ${r} $(date '+%F %T')" > "${out}"
    OUT="${base}/basics" "${G}/e2-7-basics.sh" >> "${out}" 2>&1
  ) &
  c1=$!
  (
    out="${LAB}/notes/data/e11-storm-rehearsal-r${r}.txt"
    echo "round ${r} $(date '+%F %T')" > "${out}"
    OUT="${base}/storm" "${G}/e2-1-poll-storm.sh" all-848 >> "${out}" 2>&1
  ) &
  c2=$!
  (
    out="${LAB}/notes/data/e11-roll-rehearsal-r${r}.txt"
    echo "round ${r} $(date '+%F %T')" > "${out}"
    OUT="${base}/roll" "${G}/e2-4-rolling-restart.sh" all-e11 >> "${out}" 2>&1
  ) &
  c3=$!
  wait "${c1}" "${c2}" "${c3}"
  echo "round ${r} done $(date '+%F %T')"
done
for r in ${FETCH_ROUNDS:-${ROUNDS:-1 2 3}}; do
  out="${LAB}/notes/data/e11-fetch-rehearsal-r${r}.txt"
  echo "round ${r} $(date '+%F %T')" > "${out}"
  OUT="${LAB}/target/guided/e11-r${r}/fetch" "${G}/e2-8-fetch.sh" all >> "${out}" 2>&1
  echo "fetch round ${r} done $(date '+%F %T')"
done
"${G}/e2-6-commit-fence.sh" clean
"${G}/e2-1-poll-storm.sh" clean
"${G}/e2-4-rolling-restart.sh" clean
"${G}/e2-7-basics.sh" clean
"${G}/e2-8-fetch.sh" clean
echo "rehearsal done $(date '+%F %T')"
