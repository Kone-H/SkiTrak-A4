#!/usr/bin/env bash
# Builds consumer-v3 on this Mac, installs it on the consumer EC2 in place of
# the A2 jar (same systemd service, same path), adds the RDS settings to
# /etc/skitrak/consumer.env, restarts the service and prints /health.
#
# Usage: deploy_consumer_v3.sh <consumer-public-ip> <rds-endpoint> <db-user>
# Asks for the RDS password (not echoed, never put on a command line).
set -euo pipefail

if [ $# -ne 3 ]; then
  echo "usage: $0 <consumer-public-ip> <rds-endpoint> <db-user>" >&2
  exit 1
fi
CONSUMER_IP="$1"
RDS_ENDPOINT="$2"
DB_USER="$3"
REPO="$(cd "$(dirname "$0")/../.." && pwd)"   # repo root, wherever it is cloned
KEY="${SSH_KEY:-$HOME/.ssh/cs6650.pem}"   # your EC2 key (chmod 400); override with SSH_KEY=...
PROJECT=$REPO/consumer-v3
JAR="$PROJECT/target/skitrak-consumer-v3.jar"
SSH_OPTS=(-i "$KEY" -o StrictHostKeyChecking=accept-new)

read -r -s -p "RDS password for $DB_USER: " DB_PASSWORD
echo

echo "== 1/4 build consumer-v3 (mvn clean package, tests included)"
( cd "$PROJECT" && mvn -q clean package )
ls -l "$JAR"

echo "== 2/4 copy the jar to the consumer"
scp "${SSH_OPTS[@]}" "$JAR" "ec2-user@$CONSUMER_IP:/tmp/skitrak-consumer-v3.jar"

echo "== 3/4 install the jar, add DB_* to /etc/skitrak/consumer.env"
# The settings go through stdin, so the password is not in any process list.
printf 'DB_URL=jdbc:postgresql://%s:5432/skitrak?reWriteBatchedInserts=true\nDB_USER=%s\nDB_PASSWORD=%s\n' \
    "$RDS_ENDPOINT" "$DB_USER" "$DB_PASSWORD" |
ssh "${SSH_OPTS[@]}" "ec2-user@$CONSUMER_IP" '
  set -e
  NEW=$(cat)
  # keep the A2 jar once, as a fallback
  [ -f /opt/skitrak/skitrak-consumer-a2.jar ] || sudo cp /opt/skitrak/skitrak-consumer.jar /opt/skitrak/skitrak-consumer-a2.jar
  sudo cp /tmp/skitrak-consumer-v3.jar /opt/skitrak/skitrak-consumer.jar
  # replace any old DB_* lines, keep everything else (RABBITMQ_*, threads...)
  sudo sed -i "/^DB_URL=/d;/^DB_USER=/d;/^DB_PASSWORD=/d" /etc/skitrak/consumer.env
  echo "$NEW" | sudo tee -a /etc/skitrak/consumer.env >/dev/null
  sudo chmod 600 /etc/skitrak/consumer.env
  echo "consumer.env now (password hidden):"
  sudo sed "s/^DB_PASSWORD=.*/DB_PASSWORD=****/" /etc/skitrak/consumer.env
'

echo "== 4/4 restart the consumer and check it"
ssh "${SSH_OPTS[@]}" "ec2-user@$CONSUMER_IP" '
  sudo systemctl restart skitrak-consumer
  sleep 8
  systemctl is-active skitrak-consumer
  echo "--- /health"
  curl -s localhost:8081/health; echo
  echo "--- last log lines"
  sudo journalctl -u skitrak-consumer -n 25 --no-pager
'
