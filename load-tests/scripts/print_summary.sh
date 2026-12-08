#!/usr/bin/env bash
# Prints the results of one load test in the terminal, on a clean screen,
# so it can be screenshotted for the report.
#
#   print_summary.sh                      latest run under load-tests/
#   print_summary.sh <results-folder>     a specific run
set -uo pipefail
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
ROOT=$REPO/load-tests
OUT="${1:-$(ls -dt "$ROOT"/baseline-* "$ROOT"/stress-* "$ROOT"/endurance-* 2>/dev/null | head -1)}"
[ -n "$OUT" ] && [ -f "$OUT/summary.txt" ] || { echo "no summary.txt in '${OUT:-<none>}'" >&2; exit 1; }

clear
cat "$OUT/summary.txt"
echo
if grep -q "DB monitor summary" "$OUT/db_monitor_console.txt" 2>/dev/null; then
  # same block, without the long csv path in its title line
  sed -n '/==== DB monitor summary/,$p' "$OUT/db_monitor_console.txt" \
    | sed '1s/ (.*) ====/ ====/'
else
  echo "(no DB monitor summary in this run)"
fi
echo
echo "consumer config: $(grep -o 'dbBatch=[^,]*, dbWriters=[^,]*' "$OUT/consumer_config.txt" 2>/dev/null), $(grep -o 'prefetch=[0-9]*' "$OUT/consumer_config.txt" 2>/dev/null | head -1)"
echo "results folder:  $OUT"
