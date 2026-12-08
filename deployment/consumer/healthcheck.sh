#!/usr/bin/env bash
# [Consumer EC2] /opt/skitrak/healthcheck.sh, run every 30 s by skitrak-consumer-health.timer.
#
# systemd's Restart=always only covers a process that EXITS. This covers a process that is
# alive but wedged (deadlock, GC death spiral): if /health does not answer at all 3 checks in
# a row, restart the service.
# A 503 (status DEGRADED) is NOT a reason to restart: it means the broker is unreachable and
# the app is already reconnecting by itself - a restart would only throw away the in-memory
# leaderboards.
set -u
PORT="${HEALTH_PORT:-8081}"
STATE=/tmp/skitrak-consumer-health.failures
code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "http://localhost:$PORT/health" || true)
if [ "$code" = "000" ]; then
  n=$(( $(cat "$STATE" 2>/dev/null || echo 0) + 1 ))
  echo "$n" > "$STATE"
  echo "consumer /health did not answer ($n/3)"
  if [ "$n" -ge 3 ]; then
    echo "restarting skitrak-consumer"
    systemctl restart skitrak-consumer
    echo 0 > "$STATE"
  fi
else
  echo 0 > "$STATE"
fi
