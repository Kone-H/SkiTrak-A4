#!/usr/bin/env bash
# [Any EC2: ingest, consumer or broker] Records CPU, memory and network every INTERVAL s to a CSV
# while a test runs. Start it on every instance right before the client, Ctrl-C after.
#
#   ./system_metrics.sh ingest-1.csv [interval_seconds]
#
# Columns: unix time, CPU busy %, memory used MB, memory total MB, network rx KB/s, tx KB/s.
# Reads /proc directly, so nothing to install on Amazon Linux. (CloudWatch's EC2 metrics show
# the same CPU/network at 5-min resolution - too coarse for a 1-2 minute run.)
set -euo pipefail
OUT="${1:-system_metrics.csv}"
INTERVAL="${2:-2}"
IFACE=$(ip route | awk '/default/ {print $5; exit}')

read_cpu() { awk '/^cpu / {idle=$5+$6; total=0; for (i=2;i<=NF;i++) total+=$i; print idle, total}' /proc/stat; }
read_net() { awk -v ifc="$IFACE:" '$1==ifc {print $2, $10}' /proc/net/dev; }

echo "time,cpu_pct,mem_used_mb,mem_total_mb,net_rx_kbps,net_tx_kbps" > "$OUT"
read -r idle0 total0 < <(read_cpu)
read -r rx0 tx0 < <(read_net)
echo "recording to $OUT every ${INTERVAL}s (Ctrl-C to stop)"
while sleep "$INTERVAL"; do
  read -r idle1 total1 < <(read_cpu)
  read -r rx1 tx1 < <(read_net)
  cpu=$(awk -v i=$((idle1-idle0)) -v t=$((total1-total0)) 'BEGIN {printf "%.1f", t ? 100*(t-i)/t : 0}')
  mem=$(awk '/MemTotal/ {t=$2} /MemAvailable/ {a=$2} END {printf "%d,%d", (t-a)/1024, t/1024}' /proc/meminfo)
  rx=$(( (rx1-rx0) / 1024 / INTERVAL )); tx=$(( (tx1-tx0) / 1024 / INTERVAL ))
  echo "$(date +%s),$cpu,$mem,$rx,$tx" | tee -a "$OUT"
  idle0=$idle1; total0=$total1; rx0=$rx1; tx0=$tx1
done
