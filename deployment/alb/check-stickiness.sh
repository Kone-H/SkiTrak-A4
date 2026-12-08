#!/usr/bin/env bash
# [Mac] Shows the two ALB behaviours Part 3 asks you to verify.
#   usage:  ./check-stickiness.sh skitrak-alb-123.us-west-2.elb.amazonaws.com
set -euo pipefail
ALB="${1:?ALB DNS name}"
echo "1) Without the cookie (what the load client does - java.net.http.HttpClient keeps no"
echo "   cookies) requests are spread across targets. serverId of each answer:"
for i in $(seq 1 8); do
  curl -s "http://$ALB/ski-servlet/health" | grep -o "\"serverId\":\"[^\"]*\""; done
echo "   -> compare the per-instance RequestCount in CloudWatch (target group > Monitoring),"
echo "      or the serverId field of the queued events in the RabbitMQ UI (Get messages)."
echo
echo "2) With the AWSALB cookie every request lands on the SAME target:"
JAR=$(mktemp)
curl -s -c "$JAR" "http://$ALB/ski-servlet/health" -o /dev/null
grep -o 'AWSALB[^ ]*' "$JAR" | head -1 || true
for i in $(seq 1 5); do curl -s -b "$JAR" "http://$ALB/ski-servlet/health"; echo; done
rm -f "$JAR"
echo
echo "3) WebSocket: connect, then check which server holds it - exactly one ingest server's"
echo "   /health shows wsSubscribers=1 for as long as the socket is open:"
echo "   wscat -c ws://$ALB/ski-servlet/leaderboard/7"
