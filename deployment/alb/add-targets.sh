#!/usr/bin/env bash
# [Mac] Grow the target group from 2 to 4 ingest instances (test 3), or shrink it.
#   usage:  TG_ARN=arn:... ./add-targets.sh register|deregister i-333 i-444
set -euo pipefail
: "${TG_ARN:?}"
ACTION="${1:?register|deregister}"; shift
TARGETS=""
for id in "$@"; do TARGETS="$TARGETS Id=$id,Port=8080"; done
# shellcheck disable=SC2086
aws elbv2 "${ACTION}-targets" --region "${AWS_REGION:-us-west-2}" --target-group-arn "$TG_ARN" --targets $TARGETS
aws elbv2 describe-target-health --region "${AWS_REGION:-us-west-2}" --target-group-arn "$TG_ARN" \
  --query 'TargetHealthDescriptions[].[Target.Id,TargetHealth.State]' --output table
