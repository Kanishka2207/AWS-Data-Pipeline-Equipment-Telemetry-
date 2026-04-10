#!/usr/bin/env bash
# ============================================================
# Script 04 – Run SageMaker Processing Job (Data Correction)
# ============================================================
# FREE TIER NOTE:
#   SageMaker has a limited free tier (250 hrs ml.t3.medium first 2 months).
#   This job uses ml.t3.medium and runs for ~2-5 minutes per execution.
#
# What this does:
#   1. Creates an IAM role for SageMaker (if not exists)
#   2. Uploads the processing script to S3
#   3. Submits a SageMaker Processing Job
#   4. Polls until complete
#   5. Downloads and prints the QA report
# ============================================================
set -euo pipefail

BOLD="\033[1m"; GREEN="\033[0;32m"; CYAN="\033[0;36m"; YELLOW="\033[1;33m"; RED="\033[0;31m"; RESET="\033[0m"

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
[ -f "$ROOT/.env.sh" ] && source "$ROOT/.env.sh"

REGION="${AWS_DEFAULT_REGION:-$(aws configure get region 2>/dev/null || echo 'us-east-1')}"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
S3_BUCKET="${S3BUCKETNAME:-equipment-telemetry-raw-${ACCOUNT}-${REGION}}"
JOB_NAME="equipment-data-correction-$(date +%Y%m%d-%H%M%S)"
ROLE_NAME="EquipmentTelemetrySageMakerRole"
SCRIPT_S3_KEY="sagemaker/scripts/data_correction_job.py"

echo -e "\n${BOLD}══════════════════════════════════════════════${RESET}"
echo -e "${BOLD}  SageMaker Data Correction Job${RESET}"
echo -e "${BOLD}══════════════════════════════════════════════${RESET}"
echo -e "  Job name : $JOB_NAME"
echo -e "  S3 bucket: $S3_BUCKET"
echo -e "  Region   : $REGION\n"

# ── Step 1: Create SageMaker IAM role (idempotent) ───────────────────────────
echo -e "${CYAN}[1/5] Setting up SageMaker IAM role...${RESET}"

ROLE_ARN=$(aws iam get-role --role-name "$ROLE_NAME" \
    --query 'Role.Arn' --output text 2>/dev/null || echo "")

if [ -z "$ROLE_ARN" ]; then
    TRUST_POLICY='{
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Principal": { "Service": "sagemaker.amazonaws.com" },
        "Action": "sts:AssumeRole"
      }]
    }'

    ROLE_ARN=$(aws iam create-role \
        --role-name "$ROLE_NAME" \
        --assume-role-policy-document "$TRUST_POLICY" \
        --query 'Role.Arn' --output text)

    aws iam attach-role-policy \
        --role-name "$ROLE_NAME" \
        --policy-arn "arn:aws:iam::aws:policy/AmazonSageMakerFullAccess"
    aws iam attach-role-policy \
        --role-name "$ROLE_NAME" \
        --policy-arn "arn:aws:iam::aws:policy/AmazonS3FullAccess"

    echo -e "  ${GREEN}✔${RESET} Created IAM role: $ROLE_ARN"
    echo "  Waiting 10s for IAM propagation..."
    sleep 10
else
    echo -e "  ${GREEN}✔${RESET} IAM role exists: $ROLE_ARN"
fi

# ── Step 2: Upload processing script to S3 ───────────────────────────────────
echo -e "\n${CYAN}[2/5] Uploading processing script to S3...${RESET}"
aws s3 cp "$ROOT/src/sagemaker/data_correction_job.py" \
    "s3://$S3_BUCKET/$SCRIPT_S3_KEY" \
    --region "$REGION"
echo -e "  ${GREEN}✔${RESET} Uploaded to s3://$S3_BUCKET/$SCRIPT_S3_KEY"

# ── Step 3: Submit SageMaker Processing Job ──────────────────────────────────
echo -e "\n${CYAN}[3/5] Submitting SageMaker Processing Job...${RESET}"

JOB_CONFIG=$(cat <<EOF
{
  "ProcessingJobName": "$JOB_NAME",
  "RoleArn": "$ROLE_ARN",
  "AppSpecification": {
    "ImageUri": "683313688378.dkr.ecr.us-east-1.amazonaws.com/sagemaker-scikit-learn:1.2-1-cpu-py3",
    "ContainerEntrypoint": ["python3", "/opt/ml/processing/input/code/data_correction_job.py"]
  },
  "ProcessingInputs": [
    {
      "InputName": "raw-data",
      "S3Input": {
        "S3Uri": "s3://$S3_BUCKET/raw/",
        "LocalPath": "/opt/ml/processing/input/raw",
        "S3DataType": "S3Prefix",
        "S3InputMode": "File"
      }
    },
    {
      "InputName": "code",
      "S3Input": {
        "S3Uri": "s3://$S3_BUCKET/$SCRIPT_S3_KEY",
        "LocalPath": "/opt/ml/processing/input/code",
        "S3DataType": "S3Prefix",
        "S3InputMode": "File"
      }
    }
  ],
  "ProcessingOutputConfig": {
    "Outputs": [
      {
        "OutputName": "corrected-data",
        "S3Output": {
          "S3Uri": "s3://$S3_BUCKET/sagemaker-output/$JOB_NAME/",
          "LocalPath": "/opt/ml/processing/output",
          "S3UploadMode": "EndOfJob"
        }
      }
    ]
  },
  "ProcessingResources": {
    "ClusterConfig": {
      "InstanceCount": 1,
      "InstanceType": "ml.t3.medium",
      "VolumeSizeInGB": 5
    }
  },
  "StoppingCondition": {
    "MaxRuntimeInSeconds": 600
  }
}
EOF
)

aws sagemaker create-processing-job \
    --cli-input-json "$JOB_CONFIG" \
    --region "$REGION" \
    --output text --query 'ProcessingJobArn' \
    | xargs echo "  Job ARN:"

echo -e "  ${GREEN}✔${RESET} Job submitted: $JOB_NAME"

# ── Step 4: Poll until complete ───────────────────────────────────────────────
echo -e "\n${CYAN}[4/5] Waiting for job to complete (max 10 min)...${RESET}"

for i in $(seq 1 60); do
    STATUS=$(aws sagemaker describe-processing-job \
        --processing-job-name "$JOB_NAME" \
        --region "$REGION" \
        --query 'ProcessingJobStatus' \
        --output text 2>/dev/null || echo "Unknown")

    printf "\r  Status: %-15s  (check %d/60)" "$STATUS" "$i"

    case "$STATUS" in
        Completed)
            echo -e "\n  ${GREEN}✔${RESET} Job completed!"
            break ;;
        Failed|Stopped)
            echo -e "\n  ${RED}✘${RESET} Job $STATUS"
            aws sagemaker describe-processing-job \
                --processing-job-name "$JOB_NAME" \
                --region "$REGION" \
                --query 'FailureReason' --output text 2>/dev/null || true
            exit 1 ;;
    esac
    sleep 10
done

# ── Step 5: Download and display QA report ────────────────────────────────────
echo -e "\n${CYAN}[5/5] Downloading QA report...${RESET}"
aws s3 cp \
    "s3://$S3_BUCKET/sagemaker-output/$JOB_NAME/qa_report.json" \
    /tmp/sm_qa_report.json \
    --region "$REGION" 2>/dev/null || true

if [ -f /tmp/sm_qa_report.json ]; then
    echo -e "\n  ${BOLD}QA Report:${RESET}"
    python3 -c "
import json
with open('/tmp/sm_qa_report.json') as f:
    r = json.load(f)
print(f'  Total records  : {r[\"total_records\"]}')
print(f'  Total outliers : {r[\"total_outliers\"]}')
print(f'  Outlier rate   : {r[\"outlier_rate_pct\"]}%')
for eqp, stats in r.get('per_equipment', {}).items():
    print(f'  {eqp}:')
    for sensor, s in stats.items():
        print(f'    {sensor}: {s[\"outliers\"]} outliers ({s[\"outlier_pct\"]}%), mean {s[\"mean_before\"]} -> {s[\"mean_after\"]}')
"
fi

echo -e "\n  Corrected data in S3:"
echo -e "  s3://$S3_BUCKET/sagemaker-output/$JOB_NAME/"

echo -e "\n${GREEN}════════════════════════════════════════════${RESET}"
echo -e "${GREEN}  SageMaker job complete!${RESET}"
echo -e "${GREEN}════════════════════════════════════════════${RESET}"
echo -e "  Load corrected data into Snowflake SAGEMAKER.corrected_telemetry"
echo -e "  using COPY INTO from the S3 output path above.\n"
