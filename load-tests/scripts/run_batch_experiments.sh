#!/usr/bin/env bash
# A3 Part 2 batch-size experiment, unattended.
#
# For each (DB_BATCH_SIZE, DB_FLUSH_MS) configuration:
#   1. set the batch/flush/prefetch knobs in the consumer's consumer.env, restart it
#   2. TRUNCATE lift_rides on RDS (so every run starts from an empty table)
#   3. sample the consumer's /metrics every 5 s into metrics.csv
#   4. run client-v3 with SWIPES swipes through the ALB  -> client.log
#   5. wait until the queues and the write-behind buffer are empty
#   6. record the row count and pg_stat_database deltas, a screenshot, summary.txt
# then writes one comparison table, results.csv, and restores the default config.
#
# Asks for the RDS password once at the start; everything after runs alone.
# The Mac is kept awake (caffeinate) for the whole run.
set -uo pipefail

# ---------------------------------------------------------------- settings
SWIPES="${SWIPES:-200000}"   # override: SWIPES=40000 run_batch_experiments.sh
if [ "$SWIPES" -le 32000 ]; then
  echo "SWIPES must be > 32000: client-v3 always sends a 32,000-swipe warmup first" >&2; exit 1
fi
CLIENT_THREADS=128
# "batch flush" pairs (A3: batch 100/500/1000/5000, flush 100/500/1000 ms, up to 5 runs)
CONFIGS=("100 100" "500 100" "500 500" "1000 500" "5000 1000")
DB_WRITERS=4                       # consumer default DB_WRITER_THREADS

ALB=http://skitrak-alb-1574441579.us-west-2.elb.amazonaws.com/ski-servlet
CONSUMER_IP=54.213.80.100
RDS_ENDPOINT=skitrak-db.co97ubdfjclp.us-west-2.rds.amazonaws.com
DB_USER=skitrak_db
REPO="$(cd "$(dirname "$0")/../.." && pwd)"   # repo root, wherever it is cloned
KEY="${SSH_KEY:-$HOME/.ssh/cs6650.pem}"   # your EC2 key (chmod 400); override with SSH_KEY=...
CLIENT_DIR=$REPO/client-v3
OUT_ROOT=$REPO/load-tests
SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 "ec2-user@$CONSUMER_IP")
METRICS_URL="http://$CONSUMER_IP:8081/metrics"

# keep the Mac (and the display, for screenshots) awake for the whole run
if [ -z "${UNDER_CAFFEINATE:-}" ]; then
  export UNDER_CAFFEINATE=1
  exec caffeinate -dims "$0" "$@"
fi

read -r -s -p "RDS password for $DB_USER: " DB_PASSWORD
echo
OUT="$OUT_ROOT/batch-experiments"
k=2; while [ -e "$OUT" ]; do OUT="$OUT_ROOT/batch-experiments-$k"; k=$((k + 1)); done
mkdir -p "$OUT"
exec > >(tee -a "$OUT/run.log") 2>&1
echo "results -> $OUT"

# ---------------------------------------------------------------- helpers
log() { echo "[$(date +%H:%M:%S)] $*"; }

# Runs SQL on RDS through the consumer EC2; the password goes over stdin.
sql() {
  printf '%s\n' "$DB_PASSWORD" | "${SSH[@]}" \
    "read -r PGPASSWORD; export PGPASSWORD; psql -h $RDS_ENDPOINT -U $DB_USER -d skitrak -tA -c \"$1\""
}

metric() {   # metric <json-key>  -> value from the consumer's /metrics, or empty
  curl -s -m 5 "$METRICS_URL" | python3 -I -c "import json,sys
try: print(json.load(sys.stdin).get('$1',''))
except Exception: print('')"
}

set_consumer_config() {   # batch flush prefetch
  "${SSH[@]}" "
    sudo sed -i '/^DB_BATCH_SIZE=/d;/^DB_FLUSH_MS=/d;/^PREFETCH_COUNT=/d' /etc/skitrak/consumer.env
    printf 'DB_BATCH_SIZE=%s\nDB_FLUSH_MS=%s\nPREFETCH_COUNT=%s\n' $1 $2 $3 | sudo tee -a /etc/skitrak/consumer.env >/dev/null
    sudo systemctl restart skitrak-consumer"
  for _ in $(seq 1 30); do
    [ "$(metric connected)" = "True" ] && return 0
    sleep 2
  done
  return 1
}

sampler() {   # writes one CSV row every 5 s until killed
  echo "time,epoch,swipesProcessed,dbRowsWritten,dbBatchesWritten,dbPending,totalQueueDepth,dbRowsDeadLettered,dbCircuit" > "$1"
  while true; do
    curl -s -m 4 "$METRICS_URL" | python3 -I -c "import json,sys,time
try:
  m=json.load(sys.stdin)
  print(','.join(str(x) for x in [time.strftime('%H:%M:%S'),int(time.time()),m.get('swipesProcessed'),m.get('dbRowsWritten'),m.get('dbBatchesWritten'),m.get('dbPending'),m.get('totalQueueDepth'),m.get('dbRowsDeadLettered'),m.get('dbCircuit')]))
except Exception: pass" >> "$1"
    sleep 5
  done
}

pgstat() {   # commits,blks_hit,blks_read,tup_inserted for the skitrak DB
  sql "SELECT xact_commit||','||blks_hit||','||blks_read||','||tup_inserted FROM pg_stat_database WHERE datname='skitrak'"
}

# ---------------------------------------------------------------- preflight
log "build client-v3"
( cd "$CLIENT_DIR" && mvn -q compile ) || { log "client build failed"; exit 1; }
CP="$CLIENT_DIR/target/classes:$(cat "$CLIENT_DIR/cp.txt")"

log "check RDS access"
sql "SELECT 1" >/dev/null || { log "cannot reach RDS through the consumer (wrong password?)"; exit 1; }
log "check ALB"
curl -sf -m 10 "$ALB/health" >/dev/null || { log "ALB health check failed"; exit 1; }

echo "run,batch,flush_ms,prefetch,swipes_ok,client_throughput,client_p99_ms,db_rows,db_write_rows_per_s,max_queue_depth,max_db_pending,db_dlq,commits,cache_hit_pct" > "$OUT/results.csv"

# ---------------------------------------------------------------- runs
n=0
for cfg in "${CONFIGS[@]}"; do
  n=$((n + 1))
  read -r BATCH FLUSH <<<"$cfg"
  PREFETCH=$(( BATCH * DB_WRITERS / 10 ))
  [ "$PREFETCH" -lt 200 ] && PREFETCH=200
  RUN="$OUT/run${n}_batch${BATCH}_flush${FLUSH}"
  mkdir -p "$RUN"
  echo
  log "================ run $n/${#CONFIGS[@]}: batch=$BATCH flush=${FLUSH}ms prefetch=$PREFETCH"

  if ! set_consumer_config "$BATCH" "$FLUSH" "$PREFETCH"; then
    log "consumer did not come back after the restart - skipping this run"; continue
  fi
  "${SSH[@]}" "sudo journalctl -u skitrak-consumer -n 3 --no-pager | grep -o 'ConsumerConfig{.*}'" > "$RUN/consumer_config.txt" 2>/dev/null
  sql "TRUNCATE lift_rides" >/dev/null || { log "TRUNCATE failed - skipping"; continue; }
  PG_BEFORE=$(pgstat)

  sampler "$RUN/metrics.csv" &
  SAMPLER=$!

  log "client: $SWIPES swipes, $CLIENT_THREADS threads"
  ( cd "$CLIENT_DIR" && java -cp "$CP" LoadClientMsg "$ALB" "$CLIENT_THREADS" "$SWIPES" ) > "$RUN/client.log" 2>&1
  log "client finished (exit $?)"

  # wait for the broker queues and the write-behind buffer to drain (max 15 min)
  idle=0
  for _ in $(seq 1 180); do
    depth=$(metric totalQueueDepth); pending=$(metric dbPending)
    if [ "$depth" = "0" ] && [ "$pending" = "0" ]; then
      idle=$((idle + 1)); [ "$idle" -ge 2 ] && break
    else
      idle=0
    fi
    sleep 5
  done
  sleep 5
  kill "$SAMPLER" 2>/dev/null; wait "$SAMPLER" 2>/dev/null

  PG_AFTER=$(pgstat)
  DB_ROWS=$(sql "SELECT COUNT(*) FROM lift_rides")
  curl -s -m 5 "$METRICS_URL" > "$RUN/consumer_metrics_final.json"
  screencapture -x "$RUN/screen.png" 2>/dev/null || true

  # summary: client numbers from client.log, DB numbers from metrics.csv + pg_stat
  python3 -I - "$RUN" "$n" "$BATCH" "$FLUSH" "$PREFETCH" "$DB_ROWS" "$PG_BEFORE" "$PG_AFTER" >> "$OUT/results.csv" <<'PY'
import csv, re, sys
run, n, batch, flush, prefetch, db_rows, before, after = sys.argv[1:9]
log = open(run + "/client.log", errors="replace").read()
overall = log.split("Overall", 1)[-1]
def grab(pat, text=overall):
    m = re.search(pat, text)
    return m.group(1) if m else ""
ok, thr, p99 = grab(r"Successful:\s+(\d+)"), grab(r"Throughput:\s+([\d.]+)"), grab(r"p99:\s+(\d+)")
rows = list(csv.DictReader(open(run + "/metrics.csv")))
def num(r, k):
    try: return float(r[k])
    except (TypeError, ValueError, KeyError): return 0.0
written = [(num(r, "epoch"), num(r, "dbRowsWritten")) for r in rows]
moving = [(t, w) for t, w in written if w > 0]
rate = drain = ""
if len(moving) >= 2:
    t0, w0 = moving[0]
    last = max(w for _, w in moving)
    t1 = next(t for t, w in moving if w == last)
    if t1 > t0:
        rate = f"{(last - w0) / (t1 - t0):.1f}"
max_depth = max((num(r, "totalQueueDepth") for r in rows), default=0)
max_pending = max((num(r, "dbPending") for r in rows), default=0)
dlq = max((num(r, "dbRowsDeadLettered") for r in rows), default=0)
b = [int(x) for x in before.split(",")]; a = [int(x) for x in after.split(",")]
commits = a[0] - b[0]; hit = a[1] - b[1]; read = a[2] - b[2]
hit_pct = f"{100.0 * hit / (hit + read):.2f}" if hit + read else ""
line = [n, batch, flush, prefetch, ok, thr, p99, db_rows, rate, int(max_depth), int(max_pending), int(dlq), commits, hit_pct]
print(",".join(str(x) for x in line))
with open(run + "/summary.txt", "w") as f:
    f.write(f"batch={batch} flush={flush}ms prefetch={prefetch}\n"
            f"client: ok={ok} throughput={thr}/s p99={p99}ms\n"
            f"db: rows={db_rows} write_rate={rate} rows/s commits={commits} cache_hit={hit_pct}%\n"
            f"max queue depth={int(max_depth)} max dbPending={int(max_pending)} dbDLQ={int(dlq)}\n")
PY
  log "$(cat "$RUN/summary.txt" 2>/dev/null)"
done

# ---------------------------------------------------------------- wrap up
log "restore the default consumer config (batch 500, flush 500 ms, prefetch 200)"
set_consumer_config 500 500 200 || log "WARNING: consumer did not come back after restoring the defaults"

echo
log "all runs done. comparison:"
column -s, -t < "$OUT/results.csv"
log "everything is in $OUT"
