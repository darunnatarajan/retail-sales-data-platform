#!/usr/bin/env bash
# Deletes everything the demo created. Buckets are emptied first because
# CloudFormation cannot delete a bucket that still has objects in it.
set -euo pipefail
export MSYS_NO_PATHCONV=1
export AWS_REGION=us-east-1
STACK_NAME=data-engg-demo

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" \
  --query "Stacks[0].Outputs[?OutputKey=='BucketName'].OutputValue" --output text)

aws s3 rm "s3://$BUCKET" --recursive
aws cloudformation delete-stack --stack-name "$STACK_NAME"
aws cloudformation wait stack-delete-complete --stack-name "$STACK_NAME"
aws s3 rb "s3://$STACK_NAME-artifacts-$ACCOUNT_ID" --force

echo "Stack $STACK_NAME and the artifact bucket are deleted."
echo "Not removed by this script: QuickSight datasets/dashboards and the QuickSight subscription itself."
