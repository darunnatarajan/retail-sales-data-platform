#!/usr/bin/env bash
# Starts one run of the Step Functions pipeline and waits for it to finish.
set -euo pipefail
export MSYS_NO_PATHCONV=1
export AWS_REGION=us-east-1
STACK_NAME=data-engg-demo

SM_ARN=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" \
  --query "Stacks[0].Outputs[?OutputKey=='StateMachineArn'].OutputValue" --output text)

EXEC_ARN=$(aws stepfunctions start-execution --state-machine-arn "$SM_ARN" --query executionArn --output text)
echo "Started: $EXEC_ARN"
echo "Watch it live: https://$AWS_REGION.console.aws.amazon.com/states/home?region=$AWS_REGION#/v2/executions/details/$EXEC_ARN"

while true; do
  STATUS=$(aws stepfunctions describe-execution --execution-arn "$EXEC_ARN" --query status --output text)
  [ "$STATUS" != "RUNNING" ] && break
  echo "  ...still running"
  sleep 20
done

echo "Finished: $STATUS"
aws stepfunctions describe-execution --execution-arn "$EXEC_ARN" --query "{output: output, error: error, cause: cause}"
