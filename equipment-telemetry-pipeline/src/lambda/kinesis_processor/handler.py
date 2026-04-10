"""
Lambda #1 – Kinesis Processor
─────────────────────────────
Triggered by:  Kinesis Data Stream (equipment-telemetry-stream)
Responsibilities:
  1. Decode & parse each Kinesis record (base64 JSON)
  2. Validate telemetry fields and value ranges
  3. Detect anomalies (temperature / vibration / pressure thresholds)
  4. Persist validated record to DynamoDB with 7-day TTL
  5. Archive raw JSON to S3 (partitioned by equipment/date)
  6. Publish anomaly alerts to SNS
  7. Emit custom CloudWatch metrics (records_processed, anomalies_detected)
"""

import json
import base64
import os
import time
import logging
from datetime import datetime, timezone

import boto3

# ── logging ──────────────────────────────────────────────────────────────────
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()
logger = logging.getLogger()
logger.setLevel(getattr(logging, LOG_LEVEL, logging.INFO))

# ── AWS clients (module-level for Lambda container reuse) ────────────────────
dynamodb   = boto3.resource("dynamodb")
s3_client  = boto3.client("s3")
sns_client = boto3.client("sns")
cw_client  = boto3.client("cloudwatch")

# ── environment ───────────────────────────────────────────────────────────────
DYNAMODB_TABLE        = os.environ["DYNAMODB_TABLE"]
S3_BUCKET             = os.environ["S3_BUCKET"]
SNS_TOPIC_ARN         = os.environ["SNS_TOPIC_ARN"]
TEMP_THRESHOLD        = float(os.environ.get("ANOMALY_THRESHOLD_TEMP",  "90"))
VIB_THRESHOLD         = float(os.environ.get("ANOMALY_THRESHOLD_VIB",   "8.0"))
PRESS_THRESHOLD       = float(os.environ.get("ANOMALY_THRESHOLD_PRESS", "300"))

table = dynamodb.Table(DYNAMODB_TABLE)


# ── helpers ───────────────────────────────────────────────────────────────────

def validate_telemetry(record: dict) -> tuple[bool, list[str]]:
    """Return (is_valid, list_of_issues)."""
    issues = []
    required = ["equipment_id", "timestamp", "temperature", "vibration",
                "pressure", "rpm", "equipment_type"]
    for field in required:
        if field not in record:
            issues.append(f"missing field: {field}")

    if issues:
        return False, issues

    # range checks
    checks = [
        ("temperature", record["temperature"], -40,  200),
        ("vibration",   record["vibration"],    0,   20),
        ("pressure",    record["pressure"],     0,   500),
        ("rpm",         record["rpm"],          0,   10_000),
    ]
    for name, value, lo, hi in checks:
        if value is None:
            issues.append(f"{name} is null")
        elif not (lo <= value <= hi):
            issues.append(f"{name}={value} out of range [{lo},{hi}]")

    return len(issues) == 0, issues


def detect_anomaly(record: dict) -> tuple[bool, str]:
    """Return (is_anomaly, severity)."""
    temp  = record.get("temperature", 0)
    vib   = record.get("vibration", 0)
    press = record.get("pressure", 0)

    critical = temp > TEMP_THRESHOLD * 1.2 or vib > VIB_THRESHOLD * 1.5
    if critical:
        return True, "CRITICAL"

    anomaly = temp > TEMP_THRESHOLD or vib > VIB_THRESHOLD or press > PRESS_THRESHOLD
    if anomaly:
        return True, "HIGH"

    # warn within 10 % of threshold
    near = (
        temp  > TEMP_THRESHOLD * 0.9 or
        vib   > VIB_THRESHOLD  * 0.9 or
        press > PRESS_THRESHOLD * 0.9
    )
    if near:
        return True, "MEDIUM"

    return False, "NONE"


def put_custom_metrics(namespace: str, records: int, anomalies: int,
                        invalid: int) -> None:
    """Push custom metrics to CloudWatch."""
    try:
        cw_client.put_metric_data(
            Namespace=namespace,
            MetricData=[
                {
                    "MetricName": "TelemetryRecordsProcessed",
                    "Value": records,
                    "Unit": "Count",
                },
                {
                    "MetricName": "AnomaliesDetected",
                    "Value": anomalies,
                    "Unit": "Count",
                },
                {
                    "MetricName": "InvalidRecords",
                    "Value": invalid,
                    "Unit": "Count",
                },
            ],
        )
    except Exception as exc:
        logger.warning("Failed to publish CloudWatch metrics: %s", exc)


# ── main handler ──────────────────────────────────────────────────────────────

def handler(event, context):
    logger.info("Received %d Kinesis records", len(event["Records"]))

    processed = 0
    invalid_count = 0
    anomaly_alerts = []
    now_iso = datetime.now(timezone.utc).isoformat()
    ttl_value = int(time.time()) + 86_400 * 7          # 7-day TTL

    for kinesis_record in event["Records"]:
        try:
            # 1. Decode
            raw_bytes = base64.b64decode(kinesis_record["kinesis"]["data"])
            telemetry = json.loads(raw_bytes.decode("utf-8"))
            sequence  = kinesis_record["kinesis"]["sequenceNumber"]
            logger.debug("Decoded record seq=%s eqp=%s",
                         sequence, telemetry.get("equipment_id"))

            # 2. Validate
            is_valid, issues = validate_telemetry(telemetry)
            if not is_valid:
                logger.warning("Invalid record %s: %s", sequence, issues)
                invalid_count += 1

            # 3. Anomaly detection
            is_anomaly, severity = detect_anomaly(telemetry)

            equipment_id = telemetry.get("equipment_id", "UNKNOWN")
            timestamp    = telemetry.get("timestamp", now_iso)

            # 4. Write to DynamoDB
            item = {
                **telemetry,
                "is_anomaly":    "true" if is_anomaly else "false",
                "is_valid":      is_valid,
                "severity":      severity,
                "validation_issues": issues,
                "processed_at":  now_iso,
                "ttl":           ttl_value,
                "kinesis_seq":   sequence,
            }
            # DynamoDB cannot store Python float as Decimal automatically with
            # resource; use Decimal-safe helper
            from decimal import Decimal
            safe_item = json.loads(json.dumps(item), parse_float=Decimal)
            table.put_item(Item=safe_item)
            logger.debug("DynamoDB put: eqp=%s ts=%s", equipment_id, timestamp)

            # 5. Archive to S3
            date_prefix = timestamp[:10]   # YYYY-MM-DD
            s3_key = (f"raw/{equipment_id}/{date_prefix}/"
                      f"{timestamp.replace(':', '-')}.json")
            s3_client.put_object(
                Bucket=S3_BUCKET,
                Key=s3_key,
                Body=json.dumps(telemetry, default=str),
                ContentType="application/json",
            )
            logger.debug("S3 put: s3://%s/%s", S3_BUCKET, s3_key)

            # 6. Collect anomalies for batch SNS publish
            if is_anomaly:
                anomaly_alerts.append({
                    "equipment_id":   equipment_id,
                    "equipment_type": telemetry.get("equipment_type"),
                    "timestamp":      timestamp,
                    "temperature":    telemetry.get("temperature"),
                    "vibration":      telemetry.get("vibration"),
                    "pressure":       telemetry.get("pressure"),
                    "rpm":            telemetry.get("rpm"),
                    "alert_type":     "THRESHOLD_EXCEEDED",
                    "severity":       severity,
                    "s3_key":         s3_key,
                })

            processed += 1

        except Exception as exc:
            logger.error("Failed to process record: %s", exc, exc_info=True)

    # 7. Publish anomalies to SNS (one message per batch)
    if anomaly_alerts:
        message = {
            "alert_count": len(anomaly_alerts),
            "alerts":      anomaly_alerts,
            "source":      "kinesis-processor",
            "batch_time":  now_iso,
        }
        sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=f"[EQUIPMENT ALERT] {len(anomaly_alerts)} anomalies detected",
            Message=json.dumps(message, default=str),
            MessageAttributes={
                "alert_type": {
                    "DataType":    "String",
                    "StringValue": "ANOMALY",
                },
                "severity": {
                    "DataType":    "String",
                    "StringValue": anomaly_alerts[0]["severity"],
                },
            },
        )
        logger.info("Published %d anomalies to SNS", len(anomaly_alerts))

    # 8. Custom CloudWatch metrics
    put_custom_metrics(
        namespace="EquipmentTelemetry",
        records=processed,
        anomalies=len(anomaly_alerts),
        invalid=invalid_count,
    )

    result = {
        "records_processed": processed,
        "anomalies_detected": len(anomaly_alerts),
        "invalid_records":    invalid_count,
    }
    logger.info("Batch complete: %s", result)
    return result
