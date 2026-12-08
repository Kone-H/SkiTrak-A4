#!/usr/bin/env bash
# A3 Part 4 load test (baseline / stress / endurance), unattended after the password prompt.
#
#   run_load_test.sh baseline            500,000 swipes, 128 client threads
#   run_load_test.sh stress              1,000,000 swipes, 128 client threads (same as baseline,
#                                        so the two runs are directly comparable)
#   run_load_test.sh endurance           ~25 min at ~80% of max throughput: 1,250,000 swipes
#                                        with 100 client threads (stress-flat max: 1049/s at
#                                        128 threads; 100/128 x 1049 = ~820/s = 78%, x 1525 s)
#   SWIPES=... run_load_test.sh <name>   any other size
#
# Consumer config: the best batch-experiment setting (DB_BATCH_SIZE=500,
# DB_FLUSH_MS=500, PREFETCH_COUNT=200), set explicitly before the run.
#
# Records, every 5 s while the test runs:
#   consumer_metrics.csv  write throughput (dbRowsWritten), write-behind backlog
#                         (dbPending), queue depth, aggregator backlog, lag, circuit
#   consumer_jvm.csv      consumer JVM CPU % and memory (RSS)
#   db_monitor.csv/.log   monitoring/db_monitor.sh: QPS, connections, lock waits and
#                         lock wait time, buffer hit ratio, disk I/O, WAL, DB size
# and once:
#   client.log            client throughput + POST latency mean/median/p95/p99/min/max,
#                         and the Metrics API result (also saved under load-tests/)
#   db_rows.txt           rows in lift_rides vs successful swipes
#   cloudwatch_*.json     RDS CPUUtilization / FreeableMemory, if the AWS CLI works;
#                         otherwise CLOUDWATCH_TODO.txt gives the exact time window to screenshot
#   summary.txt           the numbers for the report
set -uo pipefail

NAME="${1:-baseline}"
case "$NAME" in
  baseline) DEFAULT_SWIPES=500000 ;;
  stress)   DEFAULT_SWIPES=1000000 ;;
  endurance) DEFAULT_SWIPES=1250000 ;;
  *)        DEFAULT_SWIPES=500000 ;;
esac
SWIPES="${SWIPES:-$DEFAULT_SWIPES}"
CLIENT_THREADS=128
[ "$NAME" = "endurance" ] && CLIENT_THREADS=100      # ~80% of the max sustained throughput
ulimit -n 65536 2>/dev/null || true                # one socket per client thread, plus headroom
BATCH=500; FLUSH=500; PREFETCH=200

ALB=http://skitrak-alb-1574441579.us-west-2.elb.amazonaws.com/ski-servlet
CONSUMER_IP=54.213.80.100
INGEST_IPS=(52.34.7.210 54.218.93.164 16.146.90.34 18.237.183.38)   # lab1, ingest2, ingest3, ingest4
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
RDS_ID=skitrak-db
RDS_ENDPOINT=skitrak-db.co97ubdfjclp.us-west-2.rds.amazonaws.com
DB_USER=skitrak_db
REPO="$(cd "$(dirname "$0")/../.." && pwd)"   # repo root, wherever it is cloned
KEY="${SSH_KEY:-$HOME/.ssh/cs6650.pem}"   # your EC2 key (chmod 400); override with SSH_KEY=...
PROJECT=$REPO
CLIENT_DIR=$PROJECT/client-v3
DB_MONITOR=$PROJECT/monitoring/db_monitor.sh
SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 "ec2-user@$CONSUMER_IP")
METRICS_URL="http://$CONSUMER_IP:8081/metrics"

if [ "$SWIPES" -le 32000 ]; then
  echo "SWIPES must be > 32000 (client-v3 always sends a 32,000-swipe warmup)" >&2; exit 1
fi

# keep the Mac awake for the whole run
if [ -z "${UNDER_CAFFEINATE:-}" ]; then
  export UNDER_CAFFEINATE=1
  exec caffeinate -dims "$0" "$@"
fi

read -r -s -p "RDS password for $DB_USER: " DB_PASSWORD
echo
OUT="$PROJECT/load-tests/${NAME}-${SWIPES}"
k=2; while [ -e "$OUT" ]; do OUT="$PROJECT/load-tests/${NAME}-${SWIPES}-$k"; k=$((k + 1)); done
mkdir -p "$OUT"
exec > >(tee -a "$OUT/run.log") 2>&1
log() { echo "[$(date +%H:%M:%S)] $*"; }
log "$NAME: $SWIPES swipes, $CLIENT_THREADS client threads -> $OUT"

sql() {   # runs SQL on RDS through the consumer EC2; password over stdin
  printf '%s\n' "$DB_PASSWORD" | "${SSH[@]}" \
    "read -r PGPASSWORD; export PGPASSWORD; psql -h $RDS_ENDPOINT -U $DB_USER -d skitrak -tA -c \"$1\""
}
metric() {
  curl -s -m 5 "$METRICS_URL" | python3 -I -c "import json,sys
try: print(json.load(sys.stdin).get('$1',''))
except Exception: print('')"
}

# ---------------------------------------------------------------- preflight
log "build client-v3"
( cd "$CLIENT_DIR" && mvn -q compile ) || { log "client build failed"; exit 1; }
CP="$CLIENT_DIR/target/classes:$(cat "$CLIENT_DIR/cp.txt")"
sql "SELECT 1" >/dev/null || { log "cannot reach RDS (wrong password?)"; exit 1; }
# after an EC2 restart Tomcat is not running: start it where /health does not answer
# (setenv.sh on each ingest already has the DB settings, so no redeploy is needed)
for ip in "${INGEST_IPS[@]}"; do
  ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 "ec2-user@$ip" '
    if curl -sf -m 5 localhost:8080/ski-servlet/health >/dev/null; then echo "tomcat already up"; exit 0; fi
    /opt/tomcat9/bin/startup.sh >/dev/null 2>&1
    for i in $(seq 1 45); do curl -sf -m 3 localhost:8080/ski-servlet/health >/dev/null && { echo "tomcat started"; exit 0; }; sleep 2; done
    echo "tomcat did NOT become healthy"; exit 1' 2>/dev/null | sed "s/^/[ingest $ip] /"
done
log "waiting for the ALB to see healthy targets"
for _ in $(seq 1 30); do curl -sf -m 10 "$ALB/health" >/dev/null && break; sleep 5; done
curl -sf -m 10 "$ALB/health" >/dev/null || { log "ALB health check failed"; exit 1; }
log "ALB healthy"
[ -x "$DB_MONITOR" ] || chmod +x "$DB_MONITOR" 2>/dev/null

log "consumer config: batch=$BATCH flush=${FLUSH}ms prefetch=$PREFETCH"
"${SSH[@]}" "
  sudo sed -i '/^DB_BATCH_SIZE=/d;/^DB_FLUSH_MS=/d;/^PREFETCH_COUNT=/d' /etc/skitrak/consumer.env
  printf 'DB_BATCH_SIZE=$BATCH\nDB_FLUSH_MS=$FLUSH\nPREFETCH_COUNT=$PREFETCH\n' | sudo tee -a /etc/skitrak/consumer.env >/dev/null
  sudo systemctl restart skitrak-consumer"
for _ in $(seq 1 30); do [ "$(metric connected)" = "True" ] && break; sleep 2; done
[ "$(metric connected)" = "True" ] || { log "consumer did not come back"; exit 1; }
"${SSH[@]}" "sudo journalctl -u skitrak-consumer -n 20 --no-pager | grep -o 'ConsumerConfig{.*}' | tail -1" > "$OUT/consumer_config.txt"
log "$(cat "$OUT/consumer_config.txt")"

log "TRUNCATE lift_rides"
sql "TRUNCATE lift_rides" >/dev/null || { log "TRUNCATE failed"; exit 1; }

# ---------------------------------------------------------------- monitors
consumer_sampler() {
  echo "time,epoch,swipesProcessed,dbRowsWritten,dbBatchesWritten,dbPending,totalQueueDepth,aggregatorPending,avgLagMs,maxLagMs,consumerThreads,dbRowsDeadLettered,dbRowsFailed,dbCircuit" > "$1"
  while true; do
    curl -s -m 4 "$METRICS_URL" | python3 -I -c "import json,sys,time
try:
  m=json.load(sys.stdin)
  k=['swipesProcessed','dbRowsWritten','dbBatchesWritten','dbPending','totalQueueDepth','aggregatorPending','avgLagMs','maxLagMs','consumerThreads','dbRowsDeadLettered','dbRowsFailed','dbCircuit']
  print(','.join([time.strftime('%H:%M:%S'),str(int(time.time()))]+[str(m.get(x,'')) for x in k]))
except Exception: pass" >> "$1"
    sleep 5
  done
}
JVM_CSV="$OUT/consumer_jvm.csv"
jvm_loop() {
  echo "time,epoch,cpu_pct,rss_mb,host_mem_used_mb,host_mem_total_mb" > "$JVM_CSV"
  while true; do
    read -r cpu rss used total < <("${SSH[@]}" \
      "pid=\$(systemctl show -p MainPID --value skitrak-consumer); echo \$(ps -o %cpu=,rss= -p \$pid) \$(free -m | awk '/^Mem:/{print \$3, \$2}')" 2>/dev/null)
    [ -n "${total:-}" ] && echo "$(date +%H:%M:%S),$(date +%s),$cpu,$(( rss / 1024 )),$used,$total" >> "$JVM_CSV"
    sleep 5
  done
}

START_UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)
consumer_sampler "$OUT/consumer_metrics.csv" & P_CONS=$!
jvm_loop & P_JVM=$!
# db_monitor reads the password from piped stdin (no terminal) before any ssh
printf '%s\n' "$DB_PASSWORD" | "$DB_MONITOR" -H "$CONSUMER_IP" -o "$OUT/db_monitor.csv" 2> "$OUT/db_monitor_console.txt" &
P_DBMON=$!
sleep 20
if [ "$(wc -l < "$OUT/db_monitor.csv" 2>/dev/null || echo 0)" -lt 2 ]; then
  log "WARNING: db_monitor has no samples yet - see db_monitor_console.txt (test continues)"
else
  log "db_monitor is sampling"
fi

# ---------------------------------------------------------------- the test
CLIENT_START=$(date +%s)
log "client start"
( cd "$CLIENT_DIR" && java -cp "$CP" LoadClientMsg "$ALB" "$CLIENT_THREADS" "$SWIPES" ) > "$OUT/client.log" 2>&1
log "client finished (exit $?), $(( $(date +%s) - CLIENT_START )) s"

log "waiting for the queues and the write-behind buffer to drain"
idle=0
for _ in $(seq 1 360); do   # max 30 min
  if [ "$(metric totalQueueDepth)" = "0" ] && [ "$(metric dbPending)" = "0" ] \
     && [ "$(metric aggregatorPending)" = "0" ]; then
    idle=$((idle + 1)); [ "$idle" -ge 3 ] && break
  else
    idle=0
  fi
  sleep 5
done
sleep 10
END_UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)

kill -TERM "$P_DBMON" 2>/dev/null
for _ in $(seq 1 20); do grep -q "DB monitor summary" "$OUT/db_monitor_console.txt" 2>/dev/null && break; sleep 1; done
kill "$P_CONS" "$P_JVM" 2>/dev/null; wait "$P_CONS" "$P_JVM" 2>/dev/null
curl -s -m 5 "$METRICS_URL" > "$OUT/consumer_metrics_final.json"
DB_ROWS=$(sql "SELECT COUNT(*) FROM lift_rides")
echo "lift_rides rows: $DB_ROWS" > "$OUT/db_rows.txt"

# ---------------------------------------------------------------- CloudWatch (RDS CPU / memory)
if aws sts get-caller-identity >/dev/null 2>&1; then
  for m in CPUUtilization FreeableMemory ReadIOPS WriteIOPS DatabaseConnections; do
    aws cloudwatch get-metric-statistics --namespace AWS/RDS --metric-name "$m" \
      --dimensions Name=DBInstanceIdentifier,Value="$RDS_ID" \
      --start-time "$START_UTC" --end-time "$END_UTC" --period 60 \
      --statistics Average Maximum --output json > "$OUT/cloudwatch_$m.json" 2>&1
  done
  log "CloudWatch RDS metrics saved"
else
  cat > "$OUT/CLOUDWATCH_TODO.txt" <<EOF
The AWS CLI has no valid credentials, so RDS CPU and memory were not downloaded.
CloudWatch keeps them, so NO RERUN is needed. Screenshot them for this window:
  RDS -> Databases -> $RDS_ID -> Monitoring
  metrics: CPUUtilization, FreeableMemory (also WriteIOPS, DatabaseConnections)
  time range (UTC): $START_UTC  ->  $END_UTC
  time range (local): $(date -r "$(date -j -u -f %Y-%m-%dT%H:%M:%SZ "$START_UTC" +%s)" '+%F %T')  ->  $(date '+%F %T')
EOF
  log "AWS CLI not configured - see CLOUDWATCH_TODO.txt for the CloudWatch screenshot window"
fi

# ---------------------------------------------------------------- summary
python3 -I - "$OUT" "$DB_ROWS" "$SWIPES" > "$OUT/summary.txt" <<'PY'
import csv, re, sys, statistics
out, db_rows, swipes = sys.argv[1], sys.argv[2], sys.argv[3]
log = open(out + "/client.log", errors="replace").read()
overall = log.split("Overall", 1)[-1]
def g(p):
    m = re.search(p, overall); return m.group(1) if m else "?"
print(f"==== {out.rsplit('/',1)[-1]} ====")
print(f"client: sent {swipes}, ok {g(r'Successful:\s+(\d+)')}, failed {g(r'Failed:\s+(\d+)')}, "
      f"throughput {g(r'Throughput:\s+([\d.]+)')} swipes/s, wall {g(r'Total wall time:\s+(\d+)')} ms")
print(f"POST latency (ms): mean {g(r'Mean:\s+([\d.]+)')}, median {g(r'Median:\s+(\d+)')}, "
      f"p95 {g(r'p95:\s+(\d+)')}, p99 {g(r'p99:\s+(\d+)')}, min {g(r'Min:\s+(\d+)')}, max {g(r'Max:\s+(\d+)')}")
print(f"DB rows in lift_rides: {db_rows}")
rows = list(csv.DictReader(open(out + "/consumer_metrics.csv")))
def f(r, k):
    try: return float(r[k])
    except Exception: return None
pts = [(f(r, "epoch"), f(r, "dbRowsWritten")) for r in rows if f(r, "dbRowsWritten") is not None]
rates = [(w1 - w0) / (t1 - t0) for (t0, w0), (t1, w1) in zip(pts, pts[1:]) if t1 > t0 and w1 > w0]
if rates:
    first = next(p for p in pts if p[1] > 0); last = max(pts, key=lambda p: p[1])
    last_t = next(t for t, w in pts if w == last[1])
    avg = (last[1] - first[1]) / (last_t - first[0]) if last_t > first[0] else 0
    print(f"DB write throughput: avg {avg:.1f} rows/s, peak 5-s window {max(rates):.1f} rows/s, "
          f"median window {statistics.median(rates):.1f} rows/s")
for k, label in [("totalQueueDepth", "queue depth (ready)"), ("dbPending", "write-behind backlog"),
                 ("aggregatorPending", "aggregator backlog"), ("maxLagMs", "ingest->aggregate lag max (ms)")]:
    vals = [f(r, k) for r in rows if f(r, k) is not None and f(r, k) >= 0]   # -1 = not available
    if vals:
        print(f"{label}: peak {max(vals):.0f}, avg {sum(vals)/len(vals):.1f}")
lag = [f(r, "avgLagMs") for r in rows if f(r, "avgLagMs")]
if lag: print(f"ingest->aggregate lag avg (ms): {sum(lag)/len(lag):.1f}")
circ = {r.get("dbCircuit") for r in rows}
print(f"circuit states seen: {sorted(c for c in circ if c)}; "
      f"DLQ rows {rows[-1].get('dbRowsDeadLettered') if rows else '?'}, failed rows {rows[-1].get('dbRowsFailed') if rows else '?'}")
try:
    j = list(csv.DictReader(open(out + "/consumer_jvm.csv")))
    cpu = [float(r["cpu_pct"]) for r in j]; rss = [float(r["rss_mb"]) for r in j]
    print(f"consumer JVM: cpu avg {sum(cpu)/len(cpu):.1f}% peak {max(cpu):.1f}%; "
          f"RSS start {rss[0]:.0f} MB, end {rss[-1]:.0f} MB, peak {max(rss):.0f} MB")
except Exception:
    print("consumer JVM: no samples")

# runs longer than 15 min (endurance): one row per 5 minutes -> leaks / pool exhaustion / disk / drift
pts_all = [r for r in rows if f(r, "epoch") is not None]
if pts_all and f(pts_all[-1], "epoch") - f(pts_all[0], "epoch") > 900:
    try: jv = list(csv.DictReader(open(out + "/consumer_jvm.csv")))
    except Exception: jv = []
    try: dbm = list(csv.DictReader(open(out + "/db_monitor.csv")))
    except Exception: dbm = []
    t_start = f(pts_all[0], "epoch"); t_end = f(pts_all[-1], "epoch")
    print()
    print("drift check, one row per 5 minutes:")
    print(f"{'minutes':>9} {'dbRows/s':>9} {'maxQueue':>8} {'maxWB':>6} {'maxLagMs':>8} {'jvmCPU%':>7} {'jvmRSS_MB':>9} {'dbConns':>7} {'lockMs':>6} {'hit':>6} {'dbSizeMB':>8}")
    t = t_start
    while t < t_end:
        a, b = t, min(t + 300, t_end)
        w = [r for r in pts_all if a <= f(r, "epoch") <= b]
        wr = [(f(r, "epoch"), f(r, "dbRowsWritten")) for r in w if f(r, "dbRowsWritten") is not None]
        rate = (wr[-1][1] - wr[0][1]) / (wr[-1][0] - wr[0][0]) if len(wr) > 1 and wr[-1][0] > wr[0][0] else 0
        def mx(rs, k):
            v = [f(r, k) for r in rs if f(r, k) is not None and f(r, k) >= 0]
            return max(v) if v else 0
        def last(rs, k):
            v = [f(r, k) for r in rs if f(r, k) is not None]
            return v[-1] if v else 0
        def avg(rs, k):
            v = [f(r, k) for r in rs if f(r, k) is not None]
            return sum(v) / len(v) if v else 0
        jw = [r for r in jv if f(r, "epoch") is not None and a <= f(r, "epoch") <= b]
        dw = [r for r in dbm if f(r, "epoch") is not None and a <= f(r, "epoch") <= b]
        print(f"{(a - t_start) / 60:>4.0f}-{(b - t_start) / 60:<4.0f} {rate:>9.1f} {mx(w, 'totalQueueDepth'):>8.0f} {mx(w, 'dbPending'):>6.0f} "
              f"{mx(w, 'maxLagMs'):>8.0f} {avg(jw, 'cpu_pct'):>7.1f} {last(jw, 'rss_mb'):>9.0f} {mx(dw, 'conn_total'):>7.0f} "
              f"{mx(dw, 'lock_wait_max_ms'):>6.0f} {avg(dw, 'hit_ratio'):>6.3f} {last(dw, 'db_size_mb'):>8.0f}")
        t += 300
    print("  (jvmRSS_MB / dbSizeMB = value at the end of each window; dbConns = peak connections on the DB)")
PY
# ---------------------------------------------------------------- charts
log "drawing charts -> $OUT/charts"
python3 -I "$SCRIPT_DIR/make_charts.py" "$OUT" > "$OUT/charts_log.txt" 2>&1 || log "WARNING: chart drawing failed (see charts_log.txt)"
log "done."
sleep 2
# ---------------------------------------------------------------- final screen (for the screenshot)
"$SCRIPT_DIR/print_summary.sh" "$OUT"
echo "charts:          open $OUT/charts/dashboard.png"
