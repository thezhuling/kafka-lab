#!/usr/bin/env bash
# Three rehearsal rounds of e2-5-commit-sawtooth.sh (all 7 runs, 4.2.1).
# Summaries go to notes/data/e2-5-guided-rehearsal-r<N>.txt, logs and probe CSVs to target/guided/e2-5-r<N>/.
#   nohup caffeinate -is experiments/guided/e2-5-rehearse.sh > target/guided/e2-5-rehearse.out 2>&1 &
set -uo pipefail
LAB="$(cd "$(dirname "$0")/../.." && pwd)"
"${LAB}/bin/lab" consumer --help >/dev/null 2>&1 || true # build once
for r in ${ROUNDS:-1 2 3}; do
  out="${LAB}/notes/data/e2-5-guided-rehearsal-r${r}.txt"
  echo "round ${r} $(date '+%F %T')" > "${out}"
  OUT="${LAB}/target/guided/e2-5-r${r}" "${LAB}/experiments/guided/e2-5-commit-sawtooth.sh" all >> "${out}" 2>&1
  echo "round ${r} done $(date '+%F %T')" >> "${out}"
done
"${LAB}/experiments/guided/e2-5-commit-sawtooth.sh" clean
echo "rehearsal done $(date '+%F %T')"
