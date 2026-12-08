#!/usr/bin/env bash
# [Broker EC2, Amazon Linux 2023] Installs RabbitMQ 3.13 (+ management UI) as a Docker
# container that restarts by itself after a crash or reboot.
#
#   usage:  RABBITMQ_USER=skitrak RABBITMQ_PASS='<choose-a-password>' ./install-rabbitmq.sh
#
# Why Docker: AL2023 has no RabbitMQ/Erlang package in its default repos; the official image
# pins a matching Erlang + RabbitMQ pair in one command.
# Security group of this instance: inbound 5672 (AMQP) from the ingest + consumer security
# group, 15672 (management UI/API) from your own IP. Never 0.0.0.0/0.
set -euo pipefail
: "${RABBITMQ_USER:?set RABBITMQ_USER}"
: "${RABBITMQ_PASS:?set RABBITMQ_PASS}"

sudo dnf install -y docker
sudo systemctl enable --now docker

sudo docker rm -f rabbitmq 2>/dev/null || true
# --restart unless-stopped: Docker restarts the broker after a crash or an instance reboot.
# The named volume keeps durable queues + persistent messages across container restarts.
sudo docker run -d --name rabbitmq --hostname skitrak-broker \
  --restart unless-stopped \
  -p 5672:5672 -p 15672:15672 \
  -v rabbitmq-data:/var/lib/rabbitmq \
  -e RABBITMQ_DEFAULT_USER="$RABBITMQ_USER" \
  -e RABBITMQ_DEFAULT_PASS="$RABBITMQ_PASS" \
  rabbitmq:3.13-management

echo "Waiting for the broker..."
until sudo docker exec rabbitmq rabbitmq-diagnostics -q check_running >/dev/null 2>&1; do sleep 2; done
echo "RabbitMQ is up. UI: http://<this-instance-public-ip>:15672  (user $RABBITMQ_USER)"
echo "The exchange/queues are declared by server-v2 and the consumer on startup - nothing else to create."
