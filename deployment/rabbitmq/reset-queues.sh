#!/usr/bin/env bash
# [Broker EC2] Deletes the SkiTrak queues so the apps re-declare them with the current arguments.
#
# Needed once if queues were created by an OLDER server-v2 with different queue
# arguments (TTL, DLX, overflow, single-active-consumer): RabbitMQ refuses to re-declare an existing queue with different arguments
# (PRECONDITION_FAILED - inequivalent arg 'x-dead-letter-exchange'). Also handy to start a
# test run from empty queues. WARNING: deletes every message in them.
set -euo pipefail
for i in $(seq 1 10); do
  sudo docker exec rabbitmq rabbitmqctl delete_queue "resort.$i" || true
done
sudo docker exec rabbitmq rabbitmqctl delete_queue skitrak.dlq || true
echo "Done. Restart the consumer and the ingest servers (or just redeploy) to re-create them."
