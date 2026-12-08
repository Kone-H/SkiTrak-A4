#!/usr/bin/env bash
# Builds server-v3 on this Mac and deploys it to every ingest EC2 given:
#   - adds DB_URL / DB_USER / DB_PASSWORD to /opt/tomcat9/bin/setenv.sh
#     (keeps SERVER_ID, RABBITMQ_* and everything else as it is)
#   - replaces the WAR, (re)starts Tomcat, waits for /ski-servlet/health
#
# Usage: deploy_ingest_v3.sh <rds-endpoint> <db-user> <ingest-ip> [<ingest-ip> ...]
# Asks for the RDS password once (not echoed, never put on a command line).
set -euo pipefail

if [ $# -lt 3 ]; then
  echo "usage: $0 <rds-endpoint> <db-user> <ingest-ip> [<ingest-ip> ...]" >&2
  exit 1
fi
RDS_ENDPOINT="$1"
DB_USER="$2"
shift 2
REPO="$(cd "$(dirname "$0")/../.." && pwd)"   # repo root, wherever it is cloned
KEY="${SSH_KEY:-$HOME/.ssh/cs6650.pem}"   # your EC2 key (chmod 400); override with SSH_KEY=...
PROJECT=$REPO/server-v3
WAR="$PROJECT/target/ski-servlet.war"
SSH_OPTS=(-i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

read -r -s -p "RDS password for $DB_USER: " DB_PASSWORD
echo

echo "== build server-v3"
( cd "$PROJECT" && mvn -q clean package )
ls -l "$WAR"

failed=()
for ip in "$@"; do
  echo
  echo "================ $ip"
  if ! scp "${SSH_OPTS[@]}" "$WAR" "ec2-user@$ip:/tmp/ski-servlet.war"; then
    failed+=("$ip"); continue
  fi
  # DB settings go through stdin, so the password is not in any process list.
  if ! printf "export DB_URL='jdbc:postgresql://%s:5432/skitrak'\nexport DB_USER='%s'\nexport DB_PASSWORD='%s'\n" \
        "$RDS_ENDPOINT" "$DB_USER" "$DB_PASSWORD" |
      ssh "${SSH_OPTS[@]}" "ec2-user@$ip" '
        set -e
        NEW=$(cat)
        ENV=/opt/tomcat9/bin/setenv.sh
        [ -f "$ENV" ] || { echo "missing $ENV - create it from setenv.sh.template first"; exit 1; }
        sed -i "/^export DB_URL=/d;/^export DB_USER=/d;/^export DB_PASSWORD=/d" "$ENV"
        echo "$NEW" >> "$ENV"
        chmod 600 "$ENV"
        echo "setenv.sh (password hidden):"
        sed "s/^export DB_PASSWORD=.*/export DB_PASSWORD=****/" "$ENV"

        /opt/tomcat9/bin/shutdown.sh >/dev/null 2>&1 || true
        sleep 3
        sudo rm -rf /opt/tomcat9/webapps/ski-servlet /opt/tomcat9/webapps/ski-servlet.war \
               /opt/tomcat9/work/Catalina/localhost/ski-servlet
        cp /tmp/ski-servlet.war /opt/tomcat9/webapps/
        /opt/tomcat9/bin/startup.sh >/dev/null
        for i in $(seq 1 30); do
          if curl -sf localhost:8080/ski-servlet/health; then echo; exit 0; fi
          sleep 2
        done
        echo "health did not return 200 - last answer:"
        curl -s localhost:8080/ski-servlet/health; echo
        tail -n 30 /opt/tomcat9/logs/catalina.out
        exit 1'; then
    failed+=("$ip")
  fi
done

echo
if [ ${#failed[@]} -eq 0 ]; then
  echo "All ingest servers deployed and healthy."
else
  echo "FAILED on: ${failed[*]}"
  exit 1
fi
