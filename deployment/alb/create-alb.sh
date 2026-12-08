#!/usr/bin/env bash
# [Mac, AWS CLI configured with the Learner Lab credentials] Creates the Part 3 load balancer:
#
#   Client --HTTP :80--> ALB --HTTP :8080--> target group "skitrak-ingest" (2 or 4 ingest EC2s)
#
#   usage:
#     export VPC_ID=vpc-...                    # the VPC of the ingest instances
#     export SUBNETS="subnet-aaa subnet-bbb"   # >= 2 subnets in DIFFERENT AZs (ALB requirement)
#     export ALB_SG=sg-...                     # SG for the ALB: inbound 80 from your IP
#     export INSTANCES="i-111 i-222"           # ingest instance ids (2, later 4)
#     ./create-alb.sh
#
# The ingest instances' SG must allow inbound 8080 FROM ALB_SG (and 22 from your IP).
set -euo pipefail
: "${VPC_ID:?}"; : "${SUBNETS:?}"; : "${ALB_SG:?}"; : "${INSTANCES:?}"
REGION="${AWS_REGION:-us-west-2}"
NAME="${ALB_NAME:-skitrak-alb}"
TG_NAME="${TG_NAME:-skitrak-ingest}"

# 1. Target group with the health check the assignment specifies.
#    Path: the WAR is deployed as ski-servlet.war, so /health lives at /ski-servlet/health.
TG_ARN=$(aws elbv2 create-target-group --region "$REGION" \
  --name "$TG_NAME" --protocol HTTP --port 8080 --vpc-id "$VPC_ID" --target-type instance \
  --health-check-protocol HTTP --health-check-path /ski-servlet/health \
  --health-check-interval-seconds 30 --health-check-timeout-seconds 5 \
  --healthy-threshold-count 2 --unhealthy-threshold-count 3 \
  --matcher HttpCode=200 \
  --query 'TargetGroups[0].TargetGroupArn' --output text)
echo "target group: $TG_ARN"

# 2. Sticky sessions (required for WebSocket, Week 5) + faster failover.
#    lb_cookie: the ALB sets AWSALB; a client that sends it back is pinned to the same target.
#    An upgraded WebSocket is a single long TCP connection, so it stays on its target anyway;
#    stickiness pins the HTTP upgrade request and any RE-connect to the server that holds the
#    session. deregistration_delay 30 s (default 300): failover/scale-in tests finish sooner.
aws elbv2 modify-target-group-attributes --region "$REGION" --target-group-arn "$TG_ARN" \
  --attributes Key=stickiness.enabled,Value=true Key=stickiness.type,Value=lb_cookie \
               Key=stickiness.lb_cookie.duration_seconds,Value=86400 \
               Key=deregistration_delay.timeout_seconds,Value=30 >/dev/null

# 3. Register the ingest instances on port 8080.
TARGETS=""
for id in $INSTANCES; do TARGETS="$TARGETS Id=$id,Port=8080"; done
# shellcheck disable=SC2086
aws elbv2 register-targets --region "$REGION" --target-group-arn "$TG_ARN" --targets $TARGETS

# 4. The ALB itself (internet-facing, in >= 2 AZs).
# shellcheck disable=SC2086
ALB_ARN=$(aws elbv2 create-load-balancer --region "$REGION" --name "$NAME" \
  --type application --scheme internet-facing --subnets $SUBNETS --security-groups "$ALB_SG" \
  --query 'LoadBalancers[0].LoadBalancerArn' --output text)
echo "load balancer: $ALB_ARN"

# 5. Idle timeout > 60 s (default 60): an idle WebSocket (no leaderboard change for a while)
#    would otherwise be cut by the ALB. 300 s leaves a wide margin.
aws elbv2 modify-load-balancer-attributes --region "$REGION" --load-balancer-arn "$ALB_ARN" \
  --attributes Key=idle_timeout.timeout_seconds,Value=300 >/dev/null

# 6. Listener :80 -> target group. ALB supports the WebSocket upgrade on HTTP/HTTPS
#    listeners natively; there is no separate switch to turn on.
aws elbv2 create-listener --region "$REGION" --load-balancer-arn "$ALB_ARN" \
  --protocol HTTP --port 80 \
  --default-actions Type=forward,TargetGroupArn="$TG_ARN" >/dev/null

DNS=$(aws elbv2 describe-load-balancers --region "$REGION" --load-balancer-arns "$ALB_ARN" \
  --query 'LoadBalancers[0].DNSName' --output text)
echo
echo "ALB ready (targets need ~1 min = 2 healthy checks x 30 s):"
echo "  client baseUrl:  http://$DNS/ski-servlet"
echo "  WebSocket:       ws://$DNS/ski-servlet/leaderboard/{resortID}"
echo "  target health:   aws elbv2 describe-target-health --target-group-arn $TG_ARN --region $REGION"
