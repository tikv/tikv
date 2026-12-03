#!/bin/bash
# Run the local loop, then print the step counters each TiKV logged last.
# usage: scripts/step-counters.sh [seconds, default 300]
set -uo pipefail
cd "$(dirname "$0")/.."
scripts/local-run.sh "${1:-300}" > /tmp/local-steps.log 2>&1
out="$(ls -d runs/2026* | tail -1)"
echo "$out"
grep 'attempted=' "$out/compose.log" | tail -1 | cut -c1-260
for t in 1 2 3 4 5; do
  grep "^tikv$t .*antithesis step counters" "$out/compose.log" | tail -1 | sed 's/.*step counters"\] //' | cut -c1-420
done
echo "stale locks: $(grep -c 'lock of a committed transaction' "$out/compose.log")"
grep 'lock of a committed transaction' "$out/compose.log" | head -8 | cut -c1-260
echo "fatal or panic lines: $(grep -c 'FATAL\|panicked' "$out/compose.log")"
grep 'FATAL\|panicked' "$out/compose.log" | head -5 | cut -c1-400
cat "$out/mem.txt"
