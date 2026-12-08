#!/usr/bin/env bash
# Calls the Stats API through the ALB and prints the result on a clean screen,
# for the report screenshot (A3 Part 1: GET /skiers/{skierID}/stats).
#
#   print_stats.sh              skier 91186
#   print_stats.sh <skierID>    another skier
set -uo pipefail
ALB=http://skitrak-alb-1574441579.us-west-2.elb.amazonaws.com/ski-servlet
SKIER="${1:-91186}"
URL="$ALB/skiers/$SKIER/stats"
TMP="$(mktemp -d /tmp/stats.XXXXXX)"
trap 'rm -rf "$TMP"' EXIT

curl -s -o "$TMP/body.json" -w 'HTTP %{http_code}  %{time_total}s\n' "$URL" > "$TMP/meta.txt"
clear
echo "GET $URL"
python3 -I -m json.tool "$TMP/body.json" 2>/dev/null || cat "$TMP/body.json"
cat "$TMP/meta.txt"
