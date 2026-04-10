# Equipment Telemetry Pipeline 🏭

> **End-to-end serverless data pipeline on AWS** integrating Kinesis, Lambda, S3, DynamoDB, RDS, SNS, SQS, and CloudWatch — with a Snowflake ELT layer and SageMaker-based data correction job — simulating real-time industrial equipment telemetry ingestion, quality validation, and automated alerting.

---

## Architecture

```
  [Equipment Simulators]
         │
         ▼  PutRecords
  ┌─────────────────┐
  │  Kinesis Stream │  (1 shard, 24hr retention)
  └────────┬────────┘
           │ trigger (batch=10)
           ▼
  ┌──────────────────────────────┐
  │  Lambda: kinesis-processor   │
  │  • Decode + validate JSON    │
  │  • Detect anomalies          │
  │  • Write → DynamoDB (TTL 7d) │
  │  • Archive → S3 (raw/)       │
  │  • Anomaly → SNS publish     │
  │  • Custom CloudWatch metrics │
  └──────────┬───────────────────┘
             │
     ┌───────┴───────┐
     ▼               ▼
 DynamoDB           S3 Bucket
 (validated      (raw JSON archive,
  records)        partitioned by
                  equipment/date)
                      │
                      ▼
            ┌─────────────────┐
            │    Snowflake    │
            │  External Stage │
            │  RAW → STAGING  │
            │  → ANALYTICS    │
            │  (Task: 15 min) │
            └─────────────────┘
                      │
                      ▼
            ┌─────────────────┐
            │    SageMaker    │
            │  Processing Job │
            │  IQR + rolling  │
            │  median correct │
            └─────────────────┘

  SNS Topic (equipment-alerts)
       │
       ▼ fan-out
  SQS Queue (equipment-alert-queue)
       │  (DLQ after 3 retries)
       │ trigger (batch=5)
       ▼
  ┌──────────────────────────────┐
  │  Lambda: sqs-processor       │
  │  • Parse SNS envelope        │
  │  • Insert → RDS PostgreSQL   │
  │    (equipment_alerts table)  │
  └──────────────────────────────┘

  CloudWatch
  • Dashboard: EquipmentTelemetryPipeline
  • Alarms: Lambda errors, SQS depth, DLQ messages
  • Logs: all Lambda functions (7-day retention)
```

---

## AWS Services Used

| Service | Role | Free Tier |
|---|---|---|
| **Kinesis Data Streams** | Real-time telemetry ingestion | 1 shard free (first 12 months) |
| **Lambda** | Stream processing, alert handling | 1M req/month forever |
| **S3** | Raw telemetry archive | 5 GB forever |
| **DynamoDB** | Validated record store (TTL 7d) | 25 GB forever |
| **SNS** | Alert fan-out | 1M publishes/month forever |
| **SQS** | Alert queue with DLQ | 1M req/month forever |
| **RDS PostgreSQL** | Structured alert history | 750 hrs db.t3.micro (12 months) |
| **CloudWatch** | Monitoring, dashboards, alarms | Basic tier included |
| **SageMaker** | Data correction processing job | 250 hrs ml.t3.medium (2 months) |
| **Snowflake** | ELT layer, analytics views | 30-day / $400 free trial |

---

## Project Structure

```
equipment-telemetry-pipeline/
├── cdk/                         # AWS CDK infrastructure (Python)
│   ├── app.py
│   ├── cdk.json
│   ├── requirements.txt
│   └── stacks/
│       └── pipeline_stack.py    # All AWS resources defined here
│
├── src/
│   ├── producer/
│   │   └── telemetry_producer.py  # Simulates IoT equipment → Kinesis
│   │
│   ├── lambda/
│   │   ├── kinesis_processor/   # Lambda #1: validate + DynamoDB + S3 + SNS
│   │   │   ├── handler.py
│   │   │   └── requirements.txt
│   │   ├── sqs_processor/       # Lambda #2: alerts → RDS PostgreSQL
│   │   │   ├── handler.py
│   │   │   └── requirements.txt
│   │   └── rds_init/            # Lambda #3: bootstrap RDS schema once
│   │       ├── handler.py
│   │       └── requirements.txt
│   │
│   ├── snowflake/
│   │   ├── 01_setup.sql         # Warehouse, database, stage
│   │   ├── 02_elt_pipeline.sql  # COPY INTO + MERGE + Task (15-min schedule)
│   │   └── 03_analytics_views.sql # Views, data quality, SageMaker comparison
│   │
│   └── sagemaker/
│       ├── data_correction_job.py  # IQR + rolling-median outlier correction
│       └── requirements.txt
│
└── scripts/
    ├── 01_prerequisites.sh      # Check + install prerequisites
    ├── 02_deploy.sh             # Build Lambda packages + CDK deploy
    ├── 03_test_pipeline.sh      # Run producer + verify all outputs
    ├── 04_run_sagemaker.sh      # Submit SageMaker Processing Job
    └── 05_cleanup.sh            # Destroy all AWS resources
```

---

## Step-by-Step Deployment

### Prerequisites

You need the following installed locally:

| Tool | Version | Install |
|---|---|---|
| Python | 3.10+ | https://python.org |
| Node.js | 18+ | https://nodejs.org |
| AWS CLI | v2 | https://docs.aws.amazon.com/cli/latest/userguide/install-cliv2.html |
| AWS CDK | 2.x | `npm install -g aws-cdk` |
| Git | any | https://git-scm.com |

---

### Step 1 — Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/equipment-telemetry-pipeline.git
cd equipment-telemetry-pipeline
```

---

### Step 2 — Configure AWS CLI

```bash
aws configure
```

Enter your:
- **AWS Access Key ID** (from IAM → Users → Security credentials)
- **AWS Secret Access Key**
- **Default region**: `us-east-1` (recommended)
- **Output format**: `json`

Verify it works:
```bash
aws sts get-caller-identity
```

You should see your account ID and user ARN.

---

### Step 3 — Run prerequisites check

```bash
chmod +x scripts/*.sh
./scripts/01_prerequisites.sh
```

This checks Python, Node.js, AWS CLI, CDK, and Git. Install anything that's missing.

---

### Step 4 — Deploy all AWS infrastructure

```bash
./scripts/02_deploy.sh
```

This script:
1. Installs `pg8000` into the SQS and RDS Lambda packages
2. Creates a Python venv for CDK
3. Bootstraps CDK in your account/region (one-time)
4. Deploys the full CloudFormation stack (~8-10 minutes)

Resources created: Kinesis stream, 3 Lambda functions, S3 bucket, DynamoDB table, SNS topic, SQS queue + DLQ, RDS PostgreSQL (db.t3.micro), VPC, CloudWatch dashboard + 3 alarms.

At the end you'll see output like:
```
KinesisStreamName     = equipment-telemetry-stream
S3BucketName          = equipment-telemetry-raw-123456789-us-east-1
DynamoDBTableName     = equipment_telemetry
SNSTopicArn           = arn:aws:sns:us-east-1:...
SQSQueueUrl           = https://sqs.us-east-1.amazonaws.com/...
RDSEndpoint           = equipment-alerts-db.xxxx.us-east-1.rds.amazonaws.com
CloudWatchDashboardUrl = https://...
```

---

### Step 5 — Test the end-to-end pipeline

```bash
./scripts/03_test_pipeline.sh
```

This script:
1. Initialises the RDS schema (via rds-init Lambda)
2. Sends **50 telemetry records** to Kinesis (20% anomaly rate)
3. Waits 15 seconds for Lambda processing
4. Verifies record counts in DynamoDB
5. Verifies S3 archive files
6. Prints recent CloudWatch logs

Expected output:
- 40-45 valid records in DynamoDB
- ~10 anomaly records forwarded through SNS → SQS → RDS
- S3 files under `raw/EQP-XXX/YYYY-MM-DD/`

---

### Step 6 — View CloudWatch Dashboard

```bash
# Print the URL
aws cloudformation describe-stacks \
  --stack-name EquipmentTelemetryPipeline \
  --query 'Stacks[0].Outputs[?OutputKey==`CloudWatchDashboardUrl`].OutputValue' \
  --output text
```

Open the URL in your browser to see:
- Lambda invocations & errors
- Kinesis incoming records
- SQS queue depth (alert queue + DLQ)

---

### Step 7 — Run SageMaker Data Correction Job (optional)

```bash
./scripts/04_run_sagemaker.sh
```

This:
1. Creates an IAM role for SageMaker
2. Uploads `data_correction_job.py` to S3
3. Submits a Processing Job on `ml.t3.medium`
4. Polls until complete (~3-5 minutes)
5. Downloads and prints the QA report

Output is written to `s3://YOUR_BUCKET/sagemaker-output/JOB_NAME/`:
- `corrected_telemetry.json` — sensor readings with outliers corrected
- `qa_report.json` — per-equipment outlier statistics

---

### Step 8 — Set up Snowflake ELT (optional)

Requires a Snowflake account (free 30-day trial at https://signup.snowflake.com).

```bash
# Log into Snowflake and run the scripts in order:
# In the Snowflake worksheet UI or SnowSQL CLI:

# 1. Set up database, warehouse, stage
snowsql -a YOUR_ACCOUNT -u YOUR_USER -f src/snowflake/01_setup.sql

# 2. Run ELT pipeline (COPY INTO + MERGE + automated Task)
snowsql -a YOUR_ACCOUNT -u YOUR_USER -f src/snowflake/02_elt_pipeline.sql

# 3. Create analytics views
snowsql -a YOUR_ACCOUNT -u YOUR_USER -f src/snowflake/03_analytics_views.sql
```

**Before running 01_setup.sql**, update line 52 with your S3 bucket name:
```sql
URL = 's3://equipment-telemetry-raw-YOUR_ACCOUNT-us-east-1/raw/'
```

You also need a Snowflake Storage Integration + IAM role to allow Snowflake to read your S3 bucket. Follow: https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration

After setup, the Snowflake Task runs automatically every 15 minutes, ingesting new S3 files.

---

### Step 9 — Run a continuous load test (optional)

```bash
# Stream data continuously for 5 minutes
python3 src/producer/telemetry_producer.py \
  --stream equipment-telemetry-stream \
  --records 1000 \
  --equipment-count 5 \
  --anomaly-rate 0.20 \
  --interval 0.3

# Or push as fast as possible (burst test)
python3 src/producer/telemetry_producer.py \
  --stream equipment-telemetry-stream \
  --records 500 \
  --interval 0
```

Watch the CloudWatch dashboard update in real-time.

---

### Step 10 — Query results via AWS CLI

```bash
# Count DynamoDB records
aws dynamodb scan --table-name equipment_telemetry --select COUNT

# List S3 archive files
aws s3 ls s3://YOUR_BUCKET/raw/ --recursive | head -20

# View latest Lambda logs
aws logs tail /aws/lambda/equipment-kinesis-processor --since 10m --format short

# Check SQS queue depth
aws sqs get-queue-attributes \
  --queue-url YOUR_SQS_URL \
  --attribute-names ApproximateNumberOfMessages

# Query RDS alerts (via Lambda invoke)
aws lambda invoke \
  --function-name equipment-rds-init \
  --payload '{}' \
  --cli-binary-format raw-in-base64-out \
  /tmp/out.json && cat /tmp/out.json
```

---

### Cleanup (prevents AWS charges)

When you're done, destroy all resources:

```bash
./scripts/05_cleanup.sh
```

Type `destroy` when prompted. This deletes the entire CloudFormation stack, empties and deletes the S3 bucket, and removes RDS, Kinesis, Lambda, SQS, SNS, DynamoDB, VPC.

---

## Push to GitHub

### One-time setup

```bash
# 1. Create a new repo on GitHub (https://github.com/new)
#    Name: equipment-telemetry-pipeline
#    Visibility: Public or Private
#    Do NOT add README/gitignore (we have our own)

# 2. Initialise git in the project root
cd equipment-telemetry-pipeline
git init
git add .
git commit -m "feat: initial commit – AWS serverless equipment telemetry pipeline"

# 3. Add remote and push
git remote add origin https://github.com/YOUR_USERNAME/equipment-telemetry-pipeline.git
git branch -M main
git push -u origin main
```

### Subsequent pushes

```bash
git add .
git commit -m "your message"
git push
```

### Keep secrets out of git

The `.gitignore` excludes:
- `.env.sh` (contains stack output ARNs/URLs)
- `cdk-outputs.json`
- `cdk/.venv/`
- `**/__pycache__/`
- `*.pyc`
- `pg8000/` and other installed packages inside Lambda directories

**Never commit AWS credentials.** Use `aws configure` or IAM roles.

---

## Local Development

```bash
# Install all Python deps
pip install boto3 pandas numpy scipy pg8000

# Test producer locally (dry run – no Kinesis)
python3 src/producer/telemetry_producer.py --dry-run --records 20

# Test SageMaker job locally (no AWS needed)
python3 src/sagemaker/data_correction_job.py --local-test

# Synthesize CDK (generates CloudFormation template, no deploy)
cd cdk
pip install -r requirements.txt
cdk synth --context account=123456789 --context region=us-east-1
```

---

## Cost Estimate

With **free tier** active, the total cost for a one-day demo run is approximately **$0–$1**:

- Kinesis: ~$0.36/day per shard (not free after 12 months, free in first year)
- Lambda: Free (well under 1M requests)
- DynamoDB: Free (under 25 GB)
- S3: Free (under 5 GB)
- SNS/SQS: Free (under 1M each)
- RDS db.t3.micro: Free (750 hrs/month, first 12 months)
- SageMaker ml.t3.medium: ~$0.05/job (under free tier for first 2 months)
- CloudWatch: Free tier included

**Run `./scripts/05_cleanup.sh` immediately after your demo to avoid ongoing charges.**
