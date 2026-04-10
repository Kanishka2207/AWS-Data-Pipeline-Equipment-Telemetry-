#!/usr/bin/env bash
# ============================================================
# Script 05 – Destroy all AWS resources (prevents charges)
# ============================================================
set -euo pipefail

RED="\033[0;31m"; YELLOW="\033[1;33m"; GREEN="\033[0;32m"; BOLD="\033[1m"; RESET="\033[0m"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo -e "\n${RED}${BOLD}⚠  CLEANUP – This will DESTROY all AWS resources!${RESET}"
echo -e "${YELLOW}   This includes: Kinesis, Lambda, S3, DynamoDB, SNS, SQS, RDS, CloudWatch${RESET}\n"
read -rp "Type 'destroy' to confirm: " CONFIRM
[ "$CONFIRM" != "destroy" ] && echo "Aborted." && exit 0

REGION=$(aws configure get region 2>/dev/null || echo "us-east-1")
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)

# Empty S3 bucket first (CDK can't delete non-empty buckets)
BUCKET="equipment-telemetry-raw-${ACCOUNT}-${REGION}"
echo -e "\n${YELLOW}Emptying S3 bucket: $BUCKET...${RESET}"
aws s3 rm "s3://$BUCKET" --recursive --region "$REGION" 2>/dev/null || true

# CDK destroy
echo -e "${YELLOW}Running CDK destroy...${RESET}"
cd "$ROOT/cdk"
source .venv/bin/activate 2>/dev/null || true
cdk destroy EquipmentTelemetryPipeline \
    --context account="$ACCOUNT" \
    --context region="$REGION" \
    --force

deactivate 2>/dev/null || true

# Clean up local files
rm -f "$ROOT/.env.sh" "$ROOT/cdk-outputs.json"

echo -e "\n${GREEN}All resources destroyed. No further charges will accrue.${RESET}\n"
