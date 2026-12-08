#!/usr/bin/env bash
# [Mac] Samples the RDS PostgreSQL database every INTERVAL seconds during a load test and
# appends one CSV row per sample. Ctrl-C prints a summary for the performance report.
#
#   ./db_monitor.sh                        # RDS via the consumer EC2, all defaults below
#   ./db_monitor.sh -L -e localhost -u me  # a local database, no SSH
#   options: -H consumer IP  -k key.pem  -e DB host  -u DB user  -d DB name  -i seconds  -o out.csv
#
# RDS has no public access, so every sample runs psql ON THE CONSUMER EC2 (jump host) over
# one reused SSH connection. The consumer needs the psql client:  sudo dnf install -y postgresql16
#
# Password: asked once with `read -s` (or read from piped stdin when there is no terminal,
# so a test script can start it unattended), then written to psql's STDIN on every sample - never
# put on a command line, in an environment variable of this script, or in a file. On the
# remote side a tiny `read` moves it from stdin into PGPASSWORD for that one psql process.
#
# Columns (rates are per second over the interval, from counter deltas on the DB clock):
#   time, epoch, interval_s        sample time (local) and the interval it covers
#   qps                            delta(xact_commit + xact_rollback) / s   - pg_stat_database
#   inserts_per_s                  delta(tup_inserted) / s                  - pg_stat_database
#   conn_total, conn_active,       sessions on this DB from pg_stat_activity (this monitor's
#   conn_idle_in_tx                own session excluded)
#   lock_wait_sessions             sessions with wait_event_type = 'Lock'
#   ungranted_locks                pg_locks rows with granted = false (whole instance)
#   deadlocks                      delta(deadlocks) in the interval
#   hit_ratio                      delta(blks_hit) / delta(blks_hit + blks_read); empty if no reads
#   blks_hit_delta, blks_read_delta  raw deltas, so the summary can weight the hit ratio
#   io_reads_per_s, io_writes_per_s, io_fsyncs_per_s, io_read_bytes_per_s, io_write_bytes_per_s
#                                  pg_stat_io (PG16+, whole instance; data files only, no WAL);
#                                  bytes = ops * op_bytes on PG16/17, read_bytes/write_bytes on PG18+
#   temp_bytes                     delta(temp_bytes) in the interval        - pg_stat_database
#   lock_wait_max_ms, lock_wait_total_ms
#                                  for locks still waiting at the sample (pg_locks granted = false):
#                                  longest and summed clock_timestamp() - waitstart
#   wal_bytes_per_s, wal_writes_per_s, wal_syncs_per_s
#                                  pg_stat_wal deltas: WAL generated, write() and fsync() calls
#   db_size_mb, lift_rides_total_mb
#                                  pg_database_size, pg_total_relation_size('lift_rides') (+indexes).
#                                  The table size needs a lock on lift_rides: it runs as its own
#                                  statement with lock_timeout 200ms, so while something holds an
#                                  exclusive lock that one cell is empty (a "lock timeout" line goes
#                                  to the .log) and every other column of the sample is still recorded
#   max_connections                read once at start
#   conn_instance_total, conn_pct_of_max
#                                  client backends on the whole instance, and as % of max_connections
#   conn_by_client                 this DB's sessions per client address, "ip=count;ip=count"
#                                  (each server's Hikari pool and the consumer's show up separately)
#
# DB CPU and memory are not here: take them from RDS CloudWatch (CPUUtilization, FreeableMemory).
set -uo pipefail

# Defaults: the A3 RDS deployment (override with the options above).
CONSUMER_HOST="54.213.80.100"
KEY="${SSH_KEY:-$HOME/.ssh/cs6650.pem}"   # your EC2 key (chmod 400); override with SSH_KEY=...
SSH_USER="ec2-user"
DB_HOST="skitrak-db.co97ubdfjclp.us-west-2.rds.amazonaws.com"
DB_USER="skitrak_db"
DB_NAME="skitrak"
INTERVAL=5
OUT=""
LOCAL=0

usage() { sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-0}"; }

while getopts "LH:k:s:e:u:d:i:o:h" opt; do
  case "$opt" in
    L) LOCAL=1 ;;
    H) CONSUMER_HOST="$OPTARG" ;;
    k) KEY="$OPTARG" ;;
    s) SSH_USER="$OPTARG" ;;
    e) DB_HOST="$OPTARG" ;;
    u) DB_USER="$OPTARG" ;;
    d) DB_NAME="$OPTARG" ;;
    i) INTERVAL="$OPTARG" ;;
    o) OUT="$OPTARG" ;;
    h) usage 0 ;;
    *) usage 1 ;;
  esac
done
[ "$LOCAL" -eq 0 ] || CONSUMER_HOST=""

case "$INTERVAL" in ''|*[!0-9]*|0) echo "interval must be a positive integer" >&2; exit 1 ;; esac
if [ -n "$CONSUMER_HOST" ] && [ ! -r "$KEY" ]; then echo "cannot read key file: $KEY" >&2; exit 1; fi

HERE="$(cd "$(dirname "$0")" && pwd)"
[ -n "$OUT" ] || OUT="$HERE/results/db_$(date +%Y%m%d_%H%M%S).csv"
mkdir -p "$(dirname "$OUT")"
LOG="${OUT%.csv}.log"

log() { echo "$(date '+%F %T') $*" | tee -a "$LOG" >&2; }

# ------------------------------------------------------------------ transport

CTL_DIR="$(mktemp -d /tmp/dbmon.XXXXXX)"   # short path: ssh ControlPath must be < 104 bytes
SSH_OPTS=(-i "$KEY" -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=15
          -o StrictHostKeyChecking=accept-new
          -o ControlMaster=auto -o "ControlPath=$CTL_DIR/ssh-%C" -o ControlPersist=300)

# Remote command: no secret in it. The first stdin line is the password; the rest is SQL.
if [ -n "$CONSUMER_HOST" ]; then
  CONNINFO="host=$DB_HOST port=5432 dbname=$DB_NAME user=$DB_USER sslmode=require connect_timeout=5"
else
  CONNINFO="host=$DB_HOST port=5432 dbname=$DB_NAME user=$DB_USER connect_timeout=5"
fi
PSQL_CMD="IFS= read -r PGPASSWORD; export PGPASSWORD; exec psql -X -q -A -t -F , -v ON_ERROR_STOP=1 '$CONNINFO'"

# run_sql <sql>  -> stdout of psql; password goes in on stdin, never as an argument
run_sql() {
  if [ -n "$CONSUMER_HOST" ]; then
    { printf '%s\n' "$DB_PASSWORD"; printf '%s\n' "$1"; } \
      | ssh "${SSH_OPTS[@]}" "$SSH_USER@$CONSUMER_HOST" "$PSQL_CMD"
  else
    { printf '%s\n' "$DB_PASSWORD"; printf '%s\n' "$1"; } | bash -c "$PSQL_CMD"
  fi
}

cleanup_transport() {
  if [ -n "$CONSUMER_HOST" ]; then
    ssh "${SSH_OPTS[@]}" -O exit "$SSH_USER@$CONSUMER_HOST" >/dev/null 2>&1
  fi
  rm -rf "$CTL_DIR"
}

# ------------------------------------------------------------------ password + checks

# The password is read FIRST, before any ssh runs: an ssh started earlier would
# inherit this script's stdin and could swallow a password that is piped in
# (e.g. by an unattended load-test script: printf '%s\n' "$PW" | db_monitor.sh ...).
if [ -t 0 ]; then
  printf 'Password for %s@%s/%s: ' "$DB_USER" "$DB_HOST" "$DB_NAME" >&2
  IFS= read -rs DB_PASSWORD
  echo >&2
else
  IFS= read -r DB_PASSWORD || DB_PASSWORD=""
fi

if [ -n "$CONSUMER_HOST" ]; then
  if ! ssh "${SSH_OPTS[@]}" "$SSH_USER@$CONSUMER_HOST" 'command -v psql >/dev/null' </dev/null; then
    echo "cannot run psql on $CONSUMER_HOST (SSH failed, or install it: sudo dnf install -y postgresql16)" >&2
    cleanup_transport; exit 1
  fi
fi

# One-time facts: max_connections, and which statistics columns this server version has
# (pg_stat_io bytes: read_bytes/write_bytes on PG18+, op_bytes on PG16/17; PG18 also moved
# wal_write/wal_sync out of pg_stat_wal).
if ! INFO=$(run_sql "SELECT current_setting('max_connections'),
       (SELECT string_agg(attname, ' ') FROM pg_attribute
         WHERE attrelid = 'pg_catalog.pg_stat_io'::regclass AND attnum > 0),
       (SELECT string_agg(attname, ' ') FROM pg_attribute
         WHERE attrelid = 'pg_catalog.pg_stat_wal'::regclass AND attnum > 0);" 2>&1); then
  echo "cannot connect to $DB_NAME on $DB_HOST: $INFO" >&2
  cleanup_transport; exit 1
fi
MAX_CONN=$(printf '%s' "$INFO" | cut -d, -f1)
IO_COLS=" $(printf '%s' "$INFO" | cut -d, -f2) "
WAL_COLS=" $(printf '%s' "$INFO" | cut -d, -f3) "
case "$IO_COLS" in
  *" read_bytes "*) IO_BYTES="sum(coalesce(read_bytes,0)), sum(coalesce(write_bytes,0))" ;;
  *" op_bytes "*)   IO_BYTES="sum(coalesce(reads,0)*op_bytes), sum(coalesce(writes,0)*op_bytes)" ;;
  *) echo "pg_stat_io not found: this needs PostgreSQL 16 or newer" >&2; cleanup_transport; exit 1 ;;
esac
case "$WAL_COLS" in
  *" wal_write "*) WAL_CALLS="wal_write, wal_sync" ;;
  *)               WAL_CALLS="0, 0"; log "pg_stat_wal has no wal_write/wal_sync on this version: recorded as 0" ;;
esac

# One round trip per sample: cumulative counters + current gauges, one CSV line.
# Field order matters (parsed below); conn_by_client is last because it is free text.
# Line 2 is the lift_rides size, in its own statement: it must not stall the sample (see top).
SAMPLE_SQL="SET statement_timeout = '4s';
SELECT extract(epoch FROM clock_timestamp()),
       d.xact_commit + d.xact_rollback, d.tup_inserted, d.deadlocks,
       d.blks_hit, d.blks_read, d.temp_bytes,
       a.total, a.active, a.idle_in_tx, a.lock_waits,
       l.ungranted,
       io.*,
       l.max_ms, l.total_ms,
       w.*,
       pg_database_size(current_database()),
       (SELECT count(*) FROM pg_stat_activity
         WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()),
       (SELECT coalesce(string_agg(addr || '=' || n, ';' ORDER BY n DESC, addr), '')
          FROM (SELECT coalesce(host(client_addr), 'local') AS addr, count(*) AS n
                  FROM pg_stat_activity
                 WHERE datname = current_database() AND pid <> pg_backend_pid()
                 GROUP BY 1) c)
FROM pg_stat_database d,
     (SELECT count(*) AS total,
             count(*) FILTER (WHERE state = 'active') AS active,
             count(*) FILTER (WHERE state = 'idle in transaction') AS idle_in_tx,
             count(*) FILTER (WHERE wait_event_type = 'Lock') AS lock_waits
        FROM pg_stat_activity
       WHERE datname = current_database() AND pid <> pg_backend_pid()) a,
     (SELECT count(*) AS ungranted,
             coalesce(max(extract(epoch FROM clock_timestamp() - waitstart)) * 1000, 0) AS max_ms,
             coalesce(sum(extract(epoch FROM clock_timestamp() - waitstart)) * 1000, 0) AS total_ms
        FROM pg_locks WHERE NOT granted) l,
     (SELECT sum(coalesce(reads,0)), sum(coalesce(writes,0)), sum(coalesce(fsyncs,0)),
             $IO_BYTES
        FROM pg_stat_io) io,
     (SELECT wal_bytes, $WAL_CALLS FROM pg_stat_wal) w
WHERE d.datname = current_database();
\\set ON_ERROR_STOP off
SET lock_timeout = '200ms';
SELECT coalesce(pg_total_relation_size(to_regclass('public.lift_rides')), 0);"

HEADER="time,epoch,interval_s,qps,inserts_per_s,conn_total,conn_active,conn_idle_in_tx,lock_wait_sessions,ungranted_locks,deadlocks,hit_ratio,blks_hit_delta,blks_read_delta,io_reads_per_s,io_writes_per_s,io_fsyncs_per_s,io_read_bytes_per_s,io_write_bytes_per_s,temp_bytes,lock_wait_max_ms,lock_wait_total_ms,wal_bytes_per_s,wal_writes_per_s,wal_syncs_per_s,db_size_mb,lift_rides_total_mb,max_connections,conn_instance_total,conn_pct_of_max,conn_by_client"
if [ -s "$OUT" ]; then
  if [ "$(head -n 1 "$OUT")" != "$HEADER" ]; then
    echo "$OUT has different columns (older version of this script): use a new -o file" >&2
    cleanup_transport; exit 1
  fi
else
  echo "$HEADER" > "$OUT"
fi
START_LINE=$(($(wc -l < "$OUT") + 1))   # first row of THIS run, for the summary
STARTED=$(date +%s)
SAMPLES=0
FAILED=0
PREV=""

# ------------------------------------------------------------------ summary on Ctrl-C

summary() {
  trap - INT TERM
  cleanup_transport
  echo >&2
  tail -n +"$START_LINE" "$OUT" | awk -F, -v out="$OUT" -v secs="$(( $(date +%s) - STARTED ))" \
      -v failed="$FAILED" -v maxconn="$MAX_CONN" '
    { n++; qps += $4; if ($4 > pqps) pqps = $4; ins += $5
      if ($7 > pact) pact = $7; if ($6 > ptot) ptot = $6
      if ($9 > plw) plw = $9; if ($10 > pul) pul = $10; dl += $11
      hit += $13; rd += $14
      wps += $16; wbps += $19
      if ($21 > plwmax) plwmax = $21; if ($22 > plwtot) plwtot = $22
      wal += $23 * $3
      if (n == 1) db0 = $26; db1 = $26
      if ($27 != "") { if (!lrset) { lr0 = $27; lrset = 1 }; lr1 = $27 }
      if ($29 > pinst) pinst = $29; if ($30 > ppct) ppct = $30 }
    END {
      printf "\n==== DB monitor summary (%s) ====\n", out
      printf "duration            %d s, %d rows, %d failed samples skipped\n", secs, n, failed
      if (n == 0) { print "no complete intervals recorded"; exit }
      printf "QPS (transactions)  avg %.1f   peak %.1f\n", qps / n, pqps
      printf "inserts/s           avg %.1f\n", ins / n
      printf "connections         peak active %d   peak on this DB %d\n", pact, ptot
      printf "                    peak instance-wide %d of max_connections %d = %.1f%%\n", pinst, maxconn, ppct
      printf "lock waits          peak sessions %d   peak ungranted locks %d   deadlocks %d\n", plw, pul, dl
      printf "lock wait time      peak single wait %.0f ms   peak summed waits %.0f ms\n", plwmax, plwtot
      if (hit + rd > 0) printf "buffer hit ratio    %.4f (all intervals, weighted by block requests)\n", hit / (hit + rd)
      else              printf "buffer hit ratio    n/a (no block requests)\n"
      printf "data-file writes    avg %.1f writes/s   avg %.2f MB/s (pg_stat_io)\n", wps / n, wbps / n / 1048576
      printf "WAL written         %.1f MB total\n", wal / 1048576
      printf "DB size             %.1f -> %.1f MB (%+.1f MB);  lift_rides %.1f -> %.1f MB (%+.1f MB)\n",
             db0, db1, db1 - db0, lr0, lr1, lr1 - lr0
    }' >&2
  exit 0
}
trap summary INT TERM

# ------------------------------------------------------------------ sampling loop

log "sampling $DB_NAME on $DB_HOST every ${INTERVAL}s${CONSUMER_HOST:+ via $SSH_USER@$CONSUMER_HOST}, max_connections=$MAX_CONN -> $OUT (Ctrl-C to stop)"
while true; do
  if OUTPUT=$(run_sql "$SAMPLE_SQL" 2>>"$LOG") && CUR=$(printf '%s\n' "$OUTPUT" | sed -n 1p) \
     && [ -n "$CUR" ]; then
    LR_BYTES=$(printf '%s\n' "$OUTPUT" | sed -n 2p)   # empty if lift_rides was locked
    SAMPLES=$((SAMPLES + 1))
    if [ -n "$PREV" ]; then
      # CUR fields: 1 epoch | 2-7 counters (xacts, inserted, deadlocks, hit, read, temp)
      # 8-11 activity | 12 ungranted | 13-17 pg_stat_io counters | 18-19 lock wait ms
      # 20-22 WAL counters | 23 db size (bytes) | 24 instance client backends | 25 by client
      ROW=$(awk -F, -v prev="$PREV" -v now="$(date '+%F %T')" -v epoch="$(date +%s)" \
                -v maxconn="$MAX_CONN" -v lr="$LR_BYTES" '
        BEGIN { split(prev, p, ",") }
        { dt = $1 - p[1]
          # a counter going backwards = stats reset: skip this interval, re-baseline
          for (i = 2; i <= 7; i++)   if ($i < p[i]) { print "RESET"; exit }
          for (i = 13; i <= 17; i++) if ($i < p[i]) { print "RESET"; exit }
          for (i = 20; i <= 22; i++) if ($i < p[i]) { print "RESET"; exit }
          if (dt <= 0) { print "RESET"; exit }
          h = $5 - p[5]; r = $6 - p[6]
          printf "%s,%d,%.1f,%.1f,%.1f,%d,%d,%d,%d,%d,%d,%s,%d,%d,%.1f,%.1f,%.1f,%.0f,%.0f,%d,",
            now, epoch, dt, ($2 - p[2]) / dt, ($3 - p[3]) / dt,
            $8, $9, $10, $11, $12, $4 - p[4],
            (h + r > 0 ? sprintf("%.4f", h / (h + r)) : ""), h, r,
            ($13 - p[13]) / dt, ($14 - p[14]) / dt, ($15 - p[15]) / dt,
            ($16 - p[16]) / dt, ($17 - p[17]) / dt, $7 - p[7]
          printf "%.0f,%.0f,%.0f,%.1f,%.1f,%.1f,%s,%d,%d,%.1f,%s\n",
            $18, $19, ($20 - p[20]) / dt, ($21 - p[21]) / dt, ($22 - p[22]) / dt,
            $23 / 1048576, (lr == "" ? "" : sprintf("%.1f", lr / 1048576)), maxconn, $24,
            (maxconn > 0 ? 100 * $24 / maxconn : 0), $25 }' <<< "$CUR")
      if [ "$ROW" = "RESET" ]; then
        log "statistics were reset - interval skipped"
      else
        echo "$ROW" >> "$OUT"
        echo "$ROW" | awk -F, '{ printf "%s  qps=%s ins/s=%s conn=%s/%s (%s%% of max) lockwait=%s/%sms wal=%.2fMB/s db=%sMB clients=%s\n",
                                 $1, $4, $5, $7, $6, $30, $9, $21, $23 / 1048576, $26, $31 }' >&2
      fi
    fi
    PREV="$CUR"
  else
    FAILED=$((FAILED + 1))
    log "sample failed (see $LOG) - skipped, continuing"
  fi
  sleep "$INTERVAL"
done
