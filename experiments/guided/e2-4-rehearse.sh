#!/usr/bin/env bash
# Three rehearsal rounds of e2-4-rolling-restart.sh: all 11 runs on 4.2.1, then the three 3.6.2 runs.
# Summaries go to notes/data/e2-4-guided-rehearsal-r<N>.txt, member logs to target/guided/e2-4-r<N>/.
#   nohup setsid caffeinate -is experiments/guided/e2-4-rehearse.sh > target/guided/e2-4-rehearse.out 2>&1 &
set -uo pipefail
LAB="$(cd "$(dirname "$0")/../.." && pwd)"
for r in ${ROUNDS:-1 2 3}; do
  out="${LAB}/notes/data/e2-4-guided-rehearsal-r${r}.txt"
  echo "round ${r} $(date '+%F %T')" > "${out}"
  OUT="${LAB}/target/guided/e2-4-r${r}" "${LAB}/experiments/guided/e2-4-rolling-restart.sh" all >> "${out}" 2>&1
  OUT="${LAB}/target/guided/e2-4-r${r}" "${LAB}/experiments/guided/e2-4-rolling-restart.sh" all-362 >> "${out}" 2>&1
  echo "round ${r} done $(date '+%F %T')" >> "${out}"
done
"${LAB}/experiments/guided/e2-4-rolling-restart.sh" clean
echo "rehearsal done $(date '+%F %T')"
