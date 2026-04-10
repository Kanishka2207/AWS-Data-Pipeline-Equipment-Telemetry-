"""
Lambda #3 – RDS Init
─────────────────────
Invoked once after CDK deploy to bootstrap the PostgreSQL schema.
Creates tables, indexes, and a materialized view for alert summaries.
Safe to re-run (all DDL uses IF NOT EXISTS).
"""

import json
import os
import logging
from datetime import datetime, timezone

import boto3
import pg8000.native as pg8000

logger = logging.getLogger()
logger.setLevel(logging.INFO)

secrets_client = boto3.client("secretsmanager")

DB_SECRET_ARN = os.environ["DB_SECRET_ARN"]
DB_HOST       = os.environ["DB_HOST"]
DB_PORT       = int(os.environ.get("DB_PORT", "5432"))
DB_NAME       = os.environ["DB_NAME"]

DDL_STATEMENTS = [
    # Main alerts table
    """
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
    """,
    # Equipment registry
    """
    CREATE TABLE IF NOT EXISTS equipment_registry (
        equipment_id    VARCHAR(50)  PRIMARY KEY,
        equipment_type  VARCHAR(50)  NOT NULL,
        location        VARCHAR(100),
        install_date    DATE,
        last_seen       TIMESTAMPTZ,
        status          VARCHAR(20)  DEFAULT 'ACTIVE',
        created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
    )
    """,
    # Alert summary by equipment (aggregation table)
    """
    CREATE TABLE IF NOT EXISTS alert_summary (
        equipment_id      VARCHAR(50) PRIMARY KEY,
        total_alerts      BIGINT  DEFAULT 0,
        critical_alerts   BIGINT  DEFAULT 0,
        high_alerts       BIGINT  DEFAULT 0,
        last_alert_at     TIMESTAMPTZ,
        last_severity     VARCHAR(20),
        updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
    """,
    # Indexes
    "CREATE INDEX IF NOT EXISTS idx_alerts_equipment_id  ON equipment_alerts (equipment_id)",
    "CREATE INDEX IF NOT EXISTS idx_alerts_severity      ON equipment_alerts (severity, alert_timestamp DESC)",
    "CREATE INDEX IF NOT EXISTS idx_alerts_timestamp     ON equipment_alerts (alert_timestamp DESC)",
    "CREATE INDEX IF NOT EXISTS idx_alerts_type          ON equipment_alerts (alert_type)",
]

SEED_DATA = """
    INSERT INTO equipment_registry (equipment_id, equipment_type, location, install_date)
    VALUES
        ('EQP-001', 'COMPRESSOR',  'Plant-A Bay-1', '2022-01-15'),
        ('EQP-002', 'PUMP',        'Plant-A Bay-2', '2022-03-20'),
        ('EQP-003', 'TURBINE',     'Plant-B Bay-1', '2021-11-05'),
        ('EQP-004', 'CONVEYOR',    'Plant-B Bay-3', '2023-02-28'),
        ('EQP-005', 'COMPRESSOR',  'Plant-C Bay-1', '2022-07-10')
    ON CONFLICT (equipment_id) DO NOTHING
"""


def handler(event, context):
    logger.info("RDS Init Lambda invoked – bootstrapping schema on %s", DB_HOST)

    secret = json.loads(
        secrets_client.get_secret_value(SecretId=DB_SECRET_ARN)["SecretString"]
    )

    conn = pg8000.Connection(
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        user=secret["username"],
        password=secret["password"],
        ssl_context=True,
    )

    executed = []
    for ddl in DDL_STATEMENTS:
        stmt = ddl.strip()
        conn.run(stmt)
        executed.append(stmt[:60] + "...")
        logger.info("Executed DDL: %s", stmt[:80])

    # Seed equipment registry
    conn.run(SEED_DATA)
    logger.info("Equipment registry seeded")

    result = {
        "status": "SUCCESS",
        "ddl_statements_executed": len(executed),
        "seed_data": "equipment_registry seeded with 5 equipment records",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

    logger.info("Schema bootstrap complete: %s", result)
    return result
