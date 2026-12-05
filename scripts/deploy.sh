#!/usr/bin/env bash
# Deploys the whole platform:
#   1. generates the sample batch data
#   2. uploads deployment artifacts (Glue script, Lambda code, state machine definition)
#   3. creates or updates the CloudFormation stack
#   4. uploads the raw CSV into the data lake
set -euo pipefail
export MSYS_NO_PATHCONV=1   # stop Git Bash on Windows rewriting path-like arguments
export AWS_REGION=us-east-1
STACK_NAME=data-engg-demo
cd "$(dirname "$0")/.."

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
ARTIFACT_BUCKET="$STACK_NAME-artifacts-$ACCOUNT_ID"

python data/generate_sales_data.py

aws s3api head-bucket --bucket "$ARTIFACT_BUCKET" 2>/dev/null || aws s3 mb "s3://$ARTIFACT_BUCKET"
aws s3 cp glue/sales_etl.py "s3://$ARTIFACT_BUCKET/glue/sales_etl.py"

# Uploads the Lambda folder (zipped) and the state machine definition, and rewrites
# their local paths in the template to S3 locations
mkdir -p build
aws cloudformation package \
  --template-file infra/template.yaml \
  --s3-bucket "$ARTIFACT_BUCKET" \
  --s3-prefix packaged \
  --output-template-file build/packaged.yaml

aws cloudformation deploy \
  --stack-name "$STACK_NAME" \
  --template-file build/packaged.yaml \
  --s3-bucket "$ARTIFACT_BUCKET" \
  --s3-prefix templates \
  --parameter-overrides "ArtifactBucket=$ARTIFACT_BUCKET" \
  --capabilities CAPABILITY_NAMED_IAM \
  --no-fail-on-empty-changeset

BUCKET=$(aws cloudformation describe-stacks --stack-name "$STACK_NAME" \
  --query "Stacks[0].Outputs[?OutputKey=='BucketName'].OutputValue" --output text)

aws s3 cp data/sales.csv "s3://$BUCKET/raw/sales/sales.csv"

echo "Deployed. Data lake bucket: $BUCKET"
