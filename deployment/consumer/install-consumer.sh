#!/usr/bin/env bash
# [Mac] Builds the consumer and installs it as a systemd service on the consumer EC2.
#
#   usage:  KEY=~/labsuser.pem ./install-consumer.sh <consumer-ip>
#
# First edit consumer.env.template (broker private IP + credentials); it is copied to
# /etc/skitrak/consumer.env on the instance.
set -euo pipefail
: "${KEY:?set KEY to your .pem file}"
IP="${1:?usage: KEY=... $0 <consumer-ip>}"
HERE="$(cd "$(dirname "$0")" && pwd)"

( cd "$HERE/../../consumer" && mvn -q clean package )
scp -i "$KEY" -o StrictHostKeyChecking=accept-new \
  "$HERE/../../consumer/target/skitrak-consumer.jar" \
  "$HERE/consumer.env.template" "$HERE/skitrak-consumer.service" "$HERE/healthcheck.sh" \
  "$HERE/skitrak-consumer-health.service" "$HERE/skitrak-consumer-health.timer" \
  "ec2-user@$IP:/tmp/"
ssh -i "$KEY" "ec2-user@$IP" '
  set -e
  java -version >/dev/null 2>&1 || sudo dnf install -y java-17-amazon-corretto-headless
  sudo mkdir -p /opt/skitrak /etc/skitrak
  sudo cp /tmp/skitrak-consumer.jar /tmp/healthcheck.sh /opt/skitrak/
  sudo chmod +x /opt/skitrak/healthcheck.sh
  [ -f /etc/skitrak/consumer.env ] || sudo cp /tmp/consumer.env.template /etc/skitrak/consumer.env
  sudo cp /tmp/skitrak-consumer.service /tmp/skitrak-consumer-health.service \
          /tmp/skitrak-consumer-health.timer /etc/systemd/system/
  sudo systemctl daemon-reload
  sudo systemctl enable skitrak-consumer skitrak-consumer-health.timer
  sudo systemctl restart skitrak-consumer
  sudo systemctl start skitrak-consumer-health.timer
  sleep 5
  curl -s localhost:8081/health; echo
  echo "logs: sudo journalctl -u skitrak-consumer -f"'
