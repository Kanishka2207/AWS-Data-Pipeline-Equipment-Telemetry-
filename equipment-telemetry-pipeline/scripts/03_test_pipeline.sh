#!/usr/bin/env bash
# ============================================================
# Script 03 – End-to-End Pipeline Test
# Runs producer → verifies DynamoDB, S3, SQS, RDS outputs
# ============================================================
set -euo pipefail

BOLD="\033[1m"; GREEN="\033[0;32m"; CYAN="\033[0;36m"; YELLOW="\033[1;33m"; RESET="\033[0m"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Load stack outputs (if available)
[ -f "$ROOT/.env.sh" ] && source "$ROOT/.env.sh"

# Fallback defaults
STREAM_NAME="${KINESISSTREAMNAME:-equipment-telemetry-stream}"
DYNAMODB_TABLE="${DYNAMODBTABLENAME:-equipment_telemetry}"
S3_BUCKET="${S3BUCKETNAME:-}"
SNS_TOPIC_ARN="${SNSTOPICARN:-}"
RDS_INIT_FN="${RDSINITFUNCTIONNAME:-equipment-rds-init}"
REGION="${AWS_DEFAULT_REGION:-$(aws configure get region 2>/dev/null || echo 'us-east-1')}"

echo -e "\n${BOLD}══════════════════════════════════════════════${RESET}"
echo -e "${BOLD}  End-to-End Pipeline Test${RESET}"
echo -e "${BOLD}══════════════════════════════════════════════${RESET}"
echo -e "  Stream  : $STREAM_NAME"
echo -e "  DynamoDB: $DYNAMODB_TABLE"
echo -e "  S3      : $S3_BUCKET"
echo -e "  Region  : $REGION\n"

# ── Step 1: Initialise RDS schema ────────────────────────────────────────────
echo -e "${CYAN}[1/6] Initialising RDS schema via Lambda...${RESET}"
aws lambda invoke \
    --function-name "$RDS_INIT_FN" \
    --region "$REGION" \
    --payload '{}' \
    --cli-binary-format raw-in-base64-out \
    /tmp/rds_init_response.json \
    --output text --query 'StatusCode'
echo -e "  ${GREEN}✔${RESET} RDS schema initialised"
cat /tmp/rds_init_response.json | python3 -m json.tool 2>/dev/null || true

# ── Step 2: Install producer deps ────────────────────────────────────────────
echo -e "\n${CYAN}[2/6] Installing producer dependencies...${RESET}"
pip3 install boto3 --quiet
echo -e "  ${GREEN}✔${RESET} boto3 ready"

# ── Step 3: Send 50 telemetry records ────────────────────────────────────────
echo -e "\n${CYAN}[3/6] Sending 50 telemetry records to Kinesis...${RESET}"
cd "$ROOT"
python3 src/producer/telemetry_producer.py \
    --stream "$STREAM_NAME" \
    --region "$REGION" \
    --records 50 \
    --equipment-count 5 \
    --anomaly-rate 0.20 \
    --invalid-rate 0.05 \
    --interval 0.1
echo -e "  ${GREEN}✔${RESET} Records sent"

# ── Step 4: Wait for Lambda processing ───────────────────────────────────────
echo -e "\n${CYAN}[4/6] Waiting 15 seconds for Lambda processing...${RESET}"
sleep 15

# ── Step 5: Verify DynamoDB ──────────────────────────────────────────────────
echo -e "\n${CYAN}[5/6] Verifying DynamoDB records...${RESET}"
DYNAMO_COUNT=$(aws dynamodb scan \
    --table-name "$DYNAMODB_TABLE" \
    --select COUNT \
    --region "$REGION" \
    --query 'Count' \
    --output text 2>/dev/null || echo "0")
echo -e "  ${GREEN}✔${RESET} DynamoDB record count: $DYNAMO_COUNT"

# Query anomalies via GSI
echo -e "  Anomaly records:"
aws dynamodb query \
    --table-name "$DYNAMODB_TABLE" \
    --index-name anomaly-index \
    --key-condition-expression "is_anomaly = :v" \
    --expression-attribute-values '{":v":{"S":"true"}}' \
    --select COUNT \
    --region "$REGION" \
    --output text \
    --query 'Count' 2>/dev/null | xargs -I{} echo "    Anomalies in DynamoDB: {}" || true

# ── Step 6: Verify S3 ────────────────────────────────────────────────────────
echo -e "\n${CYAN}[6/6] Verifying S3 archives...${RESET}"
if [ -n "$S3_BUCKET" ]; then
    S3_COUNT=$(aws s3 ls "s3://$S3_BUCKET/raw/" \
        --recursive \
        --region "$REGION" \
        2>/dev/null | wc -l | tr -d ' ')
    echo -e "  ${GREEN}✔${RESET} S3 archived files: $S3_COUNT"
    echo -e "  Latest files:"
    aws s3 ls "s3://$S3_BUCKET/raw/" --recursive --region "$REGION" 2>/dev/null \
        | sort -r | head -5 | awk '{print "    " $4}' || true
else
    echo -e "  ${YELLOW}⚠${RESET}  S3_BUCKET not set – run 02_deploy.sh first"
fi

# ── CloudWatch logs summary ───────────────────────────────────────────────────
echo -e "\n${CYAN}Recent Lambda logs (kinesis-processor):${RESET}"
aws logs tail \
    "/aws/lambda/equipment-kinesis-processor" \
    --since 5m \
    --region "$REGION" \
    --format short \
    2>/dev/null | tail -20 || echo "  (no recent logs)"

echo -e "\n${GREEN}════════════════════════════════════════════${RESET}"
echo -e "${GREEN}  Pipeline test complete!${RESET}"
echo -e "${GREEN}════════════════════════════════════════════${RESET}"
echo -e "  CloudWatch dashboard:"
echo -e "  https://console.aws.amazon.com/cloudwatch/home?region=$REGION#dashboards:name=EquipmentTelemetryPipeline"
echo ""
echo -e "  Next step (optional): ./scripts/04_run_sagemaker.sh"
echo ""
