#!/usr/bin/env bash
# Prints the Metrics API result (logged by the client after a load test) as one
# compact screen for the report: every core + analytics query, its latency vs
# the A3 target, and the top rows of its result.
#
#   print_metrics.sh                     latest load-tests/metrics_*.json
#   print_metrics.sh <metrics json>      a specific one
set -uo pipefail
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
ROOT=$REPO/load-tests
F="${1:-$(ls -t "$ROOT"/metrics_*.json 2>/dev/null | head -1)}"
[ -f "$F" ] || { echo "no metrics json found" >&2; exit 1; }
clear
python3 -I - "$F" <<'PY'
import json, sys
path = sys.argv[1]
j = json.load(open(path))
p = j["parameters"]
print(f"==== Metrics API (GET /metrics) - {path.rsplit('/', 1)[-1]} ====")
print(f"generated {j['generatedAt']}   skier={p['skierId']} resort={p['resortId']} day={p['dayId']} "
      f"topN={p['topN']}   window {p['startTime'][11:19]}-{p['endTime'][11:19]} UTC")
TARGET = {"skierStats": 200, "resortLeaderboard": 100, "skierResorts": 50, "activeSkiers": 500}

def brief(name, r):
    if name == "skierStats":
        return (f"totalRuns={r['totalRuns']} totalVertical={r['totalVertical']} "
                f"resort/day groups={len(r['perResortDay'])}  first: {json.dumps(r['perResortDay'][0]) if r['perResortDay'] else '-'}")
    if isinstance(r, list):
        head = "; ".join(" ".join(f"{k}={v}" for k, v in row.items()) for row in r[:3])
        return f"{len(r)} rows  top: {head}"
    return f"{r}"

for section in ("core", "analytics"):
    print(f"\n-- {section} queries --")
    print(f"{'query':<22} {'latency':>9} {'target':>8}  result")
    for name, q in j[section].items():
        t = TARGET.get(name)
        ok = "" if t is None else ("  OK" if q["latencyMs"] <= t else "  OVER")
        tgt = f"<{t} ms" if t else "-"
        line = f"{name:<22} {q['latencyMs']:>6.1f} ms {tgt:>8}{ok:<5} {brief(name, q['result'])}"
        print(line[:150])
PY
