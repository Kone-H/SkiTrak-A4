#!/usr/bin/env bash
# Adds the Q2 / Q4 indexes on RDS and shows EXPLAIN ANALYZE before and after,
# on the rows that are in lift_rides right now (1M after the stress test).
# Asks for the RDS password once; it goes over stdin, never on a command line.
set -uo pipefail
CONSUMER_IP=54.213.80.100
RDS_ENDPOINT=skitrak-db.co97ubdfjclp.us-west-2.rds.amazonaws.com
DB_USER=skitrak_db
REPO="$(cd "$(dirname "$0")/.." && pwd)"   # repo root, wherever it is cloned
KEY="${SSH_KEY:-$HOME/.ssh/cs6650.pem}"   # your EC2 key (chmod 400); override with SSH_KEY=...
DIR=$REPO/database
SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 "ec2-user@$CONSUMER_IP")
OUT=$REPO/load-tests/index-check.txt

read -r -s -p "RDS password for $DB_USER: " DB_PASSWORD; echo
psqlf() {   # psqlf <local sql file>: runs it on RDS through the consumer EC2
  { printf '%s\n' "$DB_PASSWORD"; cat "$1"; } | "${SSH[@]}" \
    "read -r PGPASSWORD; export PGPASSWORD; psql -h $RDS_ENDPOINT -U $DB_USER -d skitrak -X -q -v ON_ERROR_STOP=1 -f -"
}
filter() { grep -E "^==|Scan|Aggregate|Execution Time"; }
TMP=$(mktemp -d /tmp/idx.XXXXXX); trap 'rm -rf "$TMP"' EXIT
printf '%s\n' '\pset tuples_only on' '\pset format unaligned' "SELECT 'rows in lift_rides: ' || COUNT(*) FROM lift_rides;" > "$TMP/count.sql"
printf '%s\n' "SELECT indexname, pg_size_pretty(pg_relation_size(indexname::regclass)) AS size FROM pg_indexes WHERE tablename = 'lift_rides' ORDER BY 1;" > "$TMP/list.sql"

{
echo "######## BEFORE (existing indexes only)"
psqlf "$TMP/count.sql"
psqlf "$DIR/q2_q4_explain.sql" | filter
echo
echo "######## CREATE INDEX + VACUUM ANALYZE"
start=$(date +%s)
{ cat "$DIR/schema.sql"; echo "VACUUM ANALYZE lift_rides;"; } > "$TMP/apply.sql"
psqlf "$TMP/apply.sql" && echo "done in $(( $(date +%s) - start )) s"
psqlf "$TMP/list.sql"
echo
echo "######## AFTER"
psqlf "$DIR/q2_q4_explain.sql" | filter
} 2>&1 | tee "$OUT"
echo
echo "saved to $OUT"
