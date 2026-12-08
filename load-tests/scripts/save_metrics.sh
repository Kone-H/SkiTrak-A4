#!/usr/bin/env bash
# Calls the Metrics API once (no load running, cache warm), saves the JSON under
# load-tests/, and prints it with print_metrics.sh, for the warm-cache screenshot.
# (The cold, right-after-the-load result is saved by client-v3 itself.)
#
#   save_metrics.sh                 -> load-tests/metrics_warm.json
#   save_metrics.sh <label>         -> load-tests/metrics_<label>.json
set -uo pipefail
ALB=http://skitrak-alb-1574441579.us-west-2.elb.amazonaws.com/ski-servlet
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
ROOT=$REPO/load-tests
LABEL="${1:-warm}"
OUT="$ROOT/metrics_${LABEL}.json"

code=$(curl -s -o "$OUT.tmp" -w '%{http_code}' --max-time 60 "$ALB/metrics")
if [ "$code" != "200" ] || ! python3 -I -m json.tool "$OUT.tmp" >/dev/null 2>&1; then
  echo "GET $ALB/metrics failed (HTTP $code)" >&2; rm -f "$OUT.tmp"; exit 1
fi
mv "$OUT.tmp" "$OUT"
"$SCRIPT_DIR/print_metrics.sh" "$OUT"
echo "saved to $OUT"
