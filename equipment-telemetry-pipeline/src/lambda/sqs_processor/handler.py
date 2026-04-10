"""
Lambda #2 – SQS Processor
──────────────────────────
Triggered by:  SQS queue (equipment-alert-queue) via SNS fan-out
Responsibilities:
  1. Read alert messages from SQS
  2. Retrieve RDS credentials from Secrets Manager
  3. Connect to PostgreSQL (pg8000 – pure Python, no native deps)
  4. Upsert alert records into equipment_alerts table
  5. Return batch item failures for partial retry support
"""

import json
import os
import logging
from datetime import datetime, timezone

import boto3
import pg8000.native as pg8000

# ── logging ───────────────────────────────────────────────────────────────────
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO").upper()
logger = logging.getLogger()
logger.setLevel(getattr(logging, LOG_LEVEL, logging.INFO))

# ── AWS clients ───────────────────────────────────────────────────────────────
secrets_client = boto3.client("secretsmanager")

# ── environment ───────────────────────────────────────────────────────────────
DB_SECRET_ARN = os.environ["DB_SECRET_ARN"]
DB_HOST       = os.environ["DB_HOST"]
DB_PORT       = int(os.environ.get("DB_PORT", "5432"))
DB_NAME       = os.environ["DB_NAME"]

# ── DB connection (reused across warm invocations) ────────────────────────────
_db_conn = None


def get_db_connection():
    global _db_conn
    if _db_conn is not None:
        # Ping to check liveness
        try:
            _db_conn.run("SELECT 1")
            return _db_conn
        except Exception:
            logger.warning("Stale DB connection – reconnecting")
            _db_conn = None

    secret = json.loads(
        secrets_client.get_secret_value(SecretId=DB_SECRET_ARN)["SecretString"]
    )

    logger.info("Connecting to RDS at %s:%d/%s", DB_HOST, DB_PORT, DB_NAME)
    _db_conn = pg8000.Connection(
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        user=secret["username"],
        password=secret["password"],
        ssl_context=True,        # RDS requires SSL
    )

    # Ensure table exists (idempotent DDL)
    _db_conn.run("""
        CREATE TABLE IF NOT EXISTS equipment_alerts (
            id              BIGSERIAL PRIMARY KEY,
            equipment_id    VARCHAR(50)   NOT NULL,
            equipment_type  VARCHAR(50),
            alert_timestamp TIMESTAMPTZ   NOT NULL,
            alert_type      VARCHAR(50)   NOT NULL DEFAULT 'THRESHOLD_EXCEEDED',
            severity        VARCHAR(20)   NOT NULL DEFAULT 'HIGH',
            temperature     NUMERIC(6,2),
            vibration       NUMERIC(6,3),
            pressure        NUMERIC(8,2),
            rpm             NUMERIC(8,2),
            s3_key          TEXT,
            raw_payload     JSONB,
            created_at      TIMESTAMPTZ   NOT NULL DEFAULT NOW()
        )
    """)
    _db_conn.run("""
        CREATE INDEX IF NOT EXISTS idx_alerts_equipment_id
            ON equipment_alerts (equipment_id)
    """)
    _db_conn.run("""
        CREATE INDEX IF NOT EXISTS idx_alerts_severity
            ON equipment_alerts (severity, alert_timestamp DESC)
    """)

    logger.info("DB connection ready")
    return _db_conn


def insert_alert(conn, alert: dict) -> None:
    """Insert a single alert row into RDS."""
    conn.run(
        """
        INSERT INTO equipment_alerts
            (equipment_id, equipment_type, alert_timestamp, alert_type,
             severity, temperature, vibration, pressure, rpm, s3_key, raw_payload)
        VALUES
            (:equipment_id, :equipment_type, :alert_timestamp, :alert_type,
             :severity, :temperature, :vibration, :pressure, :rpm, :s3_key, :raw_payload)
        """,
        equipment_id=alert.get("equipment_id"),
        equipment_type=alert.get("equipment_type"),
        alert_timestamp=alert.get("timestamp", datetime.now(timezone.utc).isoformat()),
        alert_type=alert.get("alert_type", "THRESHOLD_EXCEEDED"),
        severity=alert.get("severity", "HIGH"),
        temperature=alert.get("temperature"),
        vibration=alert.get("vibration"),
        pressure=alert.get("pressure"),
        rpm=alert.get("rpm"),
        s3_key=alert.get("s3_key"),
        raw_payload=json.dumps(alert),
    )


# ── main handler ──────────────────────────────────────────────────────────────

def handler(event, context):
    logger.info("Processing %d SQS messages", len(event["Records"]))

    conn = get_db_connection()
    batch_item_failures = []
    total_alerts = 0

    for sqs_record in event["Records"]:
        message_id = sqs_record["messageId"]
        try:
            body = json.loads(sqs_record["body"])

            # SNS wraps the kinesis-processor's JSON in a "Message" field
            if "Message" in body:
                payload = json.loads(body["Message"])
            else:
                payload = body

            alerts = payload.get("alerts", [])
            if not alerts:
                logger.warning("msg=%s had no alerts – skipping", message_id)
                continue

            for alert in alerts:
                insert_alert(conn, alert)
                total_alerts += 1
                logger.debug("Inserted alert for eqp=%s sev=%s",
                             alert.get("equipment_id"), alert.get("severity"))

            logger.info("msg=%s processed %d alerts", message_id, len(alerts))

        except Exception as exc:
            logger.error("Failed to process msg=%s: %s", message_id, exc,
                         exc_info=True)
            # Report failure so SQS can retry this specific message
            batch_item_failures.append({"itemIdentifier": message_id})

    logger.info("Batch complete: %d alerts inserted, %d failures",
                total_alerts, len(batch_item_failures))

    return {
        "batchItemFailures": batch_item_failures,
        "total_alerts_inserted": total_alerts,
    }
