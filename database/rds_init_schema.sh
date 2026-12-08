#!/usr/bin/env bash
# Loads SkiTrak-System/database/schema.sql into the RDS database, going
# through the consumer EC2 (RDS has no public access; only the consumer and
# ingest security groups may reach port 5432).
#
# Usage: rds_init_schema.sh <consumer-public-ip> <rds-endpoint> [db-user]
# psql asks for the RDS master password (twice: load, then check).
set -euo pipefail

if [ $# -lt 2 ] || [ $# -gt 3 ]; then
  echo "usage: $0 <consumer-public-ip> <rds-endpoint> [db-user]" >&2
  exit 1
fi
CONSUMER_IP="$1"
RDS_ENDPOINT="$2"
DB_USER="${3:-postgres}"
REPO="$(cd "$(dirname "$0")/.." && pwd)"   # repo root, wherever it is cloned
KEY="${SSH_KEY:-$HOME/.ssh/cs6650.pem}"   # your EC2 key (chmod 400); override with SSH_KEY=...
SCHEMA=$REPO/database/schema.sql

echo "== 1/3 copy schema.sql to the consumer"
scp -i "$KEY" -o StrictHostKeyChecking=accept-new "$SCHEMA" "ec2-user@$CONSUMER_IP:~/schema.sql"

echo "== 2/3 install the PostgreSQL 16 client on the consumer (skipped if present)"
ssh -i "$KEY" "ec2-user@$CONSUMER_IP" \
  'command -v psql >/dev/null || sudo dnf install -y postgresql16'

echo "== 3/3 run schema.sql on RDS, then list tables and indexes"
ssh -t -i "$KEY" "ec2-user@$CONSUMER_IP" \
  "psql -h '$RDS_ENDPOINT' -U '$DB_USER' -d skitrak -f ~/schema.sql && \
   psql -h '$RDS_ENDPOINT' -U '$DB_USER' -d skitrak -c '\dt' -c '\di'"
