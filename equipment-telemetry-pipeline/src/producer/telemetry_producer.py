#!/usr/bin/env python3
"""
Equipment Telemetry Producer
─────────────────────────────
Simulates real-time IoT sensor data from industrial equipment and
streams it to AWS Kinesis Data Stream.

Usage:
  python telemetry_producer.py --stream equipment-telemetry-stream \\
         --equipment-count 5 --records 100 --interval 0.5

Equipment types simulated:
  COMPRESSOR | PUMP | TURBINE | CONVEYOR

Each record contains:
  equipment_id, equipment_type, timestamp,
  temperature (°C), vibration (mm/s), pressure (PSI), rpm,
  location, firmware_version

Anomaly injection (configurable):
  --anomaly-rate 0.1  →  10% of records exceed thresholds
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

import boto3
from botocore.exceptions import ClientError

# ── Equipment catalogue ────────────────────────────────────────────────────────
EQUIPMENT_CATALOGUE = [
    {"id": "EQP-001", "type": "COMPRESSOR",  "location": "Plant-A Bay-1",
     "base_temp": 65,  "base_vib": 3.2,  "base_press": 180, "base_rpm": 3500},
    {"id": "EQP-002", "type": "PUMP",        "location": "Plant-A Bay-2",
     "base_temp": 55,  "base_vib": 2.8,  "base_press": 120, "base_rpm": 1450},
    {"id": "EQP-003", "type": "TURBINE",     "location": "Plant-B Bay-1",
     "base_temp": 75,  "base_vib": 4.5,  "base_press": 250, "base_rpm": 6000},
    {"id": "EQP-004", "type": "CONVEYOR",    "location": "Plant-B Bay-3",
     "base_temp": 40,  "base_vib": 1.5,  "base_press": 80,  "base_rpm": 400},
    {"id": "EQP-005", "type": "COMPRESSOR",  "location": "Plant-C Bay-1",
     "base_temp": 68,  "base_vib": 3.5,  "base_press": 190, "base_rpm": 3600},
]

FIRMWARE_VERSIONS = ["v2.1.4", "v2.2.0", "v2.3.1", "v3.0.0"]


def jitter(value: float, pct: float = 0.05) -> float:
    """Add ±pct random variation to a base value."""
    return round(value * (1 + random.uniform(-pct, pct)), 3)


def generate_normal_record(equipment: dict) -> dict:
    """Generate a telemetry record within normal operating ranges."""
    return {
        "record_id":       str(uuid.uuid4()),
        "equipment_id":    equipment["id"],
        "equipment_type":  equipment["type"],
        "location":        equipment["location"],
        "firmware_version": random.choice(FIRMWARE_VERSIONS),
        "timestamp":       datetime.now(timezone.utc).isoformat(),
        "temperature":     jitter(equipment["base_temp"],   pct=0.08),
        "vibration":       jitter(equipment["base_vib"],    pct=0.10),
        "pressure":        jitter(equipment["base_press"],  pct=0.06),
        "rpm":             jitter(equipment["base_rpm"],    pct=0.04),
        "status":          "RUNNING",
        "tags": {
            "region":      "us-east-1",
            "environment": "production",
        },
    }


def generate_anomalous_record(equipment: dict) -> dict:
    """Generate a record with at least one sensor reading beyond thresholds."""
    record = generate_normal_record(equipment)
    anomaly_type = random.choice(["temperature", "vibration", "pressure", "multi"])

    if anomaly_type in ("temperature", "multi"):
        record["temperature"] = round(random.uniform(91, 130), 2)
    if anomaly_type in ("vibration", "multi"):
        record["vibration"]   = round(random.uniform(8.1, 15.0), 3)
    if anomaly_type == "pressure":
        record["pressure"]    = round(random.uniform(301, 450), 2)

    record["status"] = "WARNING"
    return record


def generate_invalid_record(equipment: dict) -> dict:
    """Occasionally generate a malformed/missing-field record for quality testing."""
    record = generate_normal_record(equipment)
    drop_field = random.choice(["temperature", "vibration", "pressure", "rpm"])
    del record[drop_field]
    record["status"] = "ERROR"
    return record


def send_batch(client, stream_name: str, records: list[dict]) -> dict:
    """Send a batch of records to Kinesis (max 500 per call)."""
    kinesis_records = [
        {
            "Data":         json.dumps(r, default=str).encode("utf-8"),
            "PartitionKey": r["equipment_id"],
        }
        for r in records
    ]

    response = client.put_records(
        StreamName=stream_name,
        Records=kinesis_records,
    )

    failed = response.get("FailedRecordCount", 0)
    if failed:
        print(f"  ⚠  {failed}/{len(records)} records failed – Kinesis may be throttling")

    return response


def print_summary(record: dict, is_anomaly: bool, is_invalid: bool) -> None:
    tag = "🔴 ANOMALY" if is_anomaly else ("⚠️  INVALID" if is_invalid else "✅ normal ")
    print(
        f"  {tag}  {record['equipment_id']} ({record['equipment_type']:10s}) "
        f"temp={record.get('temperature','N/A'):>6}°C  "
        f"vib={record.get('vibration','N/A'):>5}mm/s  "
        f"press={record.get('pressure','N/A'):>6}PSI"
    )


def main():
    parser = argparse.ArgumentParser(description="Equipment Telemetry Producer")
    parser.add_argument("--stream",           default="equipment-telemetry-stream",
                        help="Kinesis stream name")
    parser.add_argument("--region",           default="us-east-1")
    parser.add_argument("--equipment-count",  type=int, default=5,
                        help="Number of equipment units to simulate (max 5)")
    parser.add_argument("--records",          type=int, default=50,
                        help="Total records to send")
    parser.add_argument("--interval",         type=float, default=0.2,
                        help="Seconds between records (0 = as fast as possible)")
    parser.add_argument("--anomaly-rate",     type=float, default=0.15,
                        help="Fraction of records that are anomalous (0.0–1.0)")
    parser.add_argument("--invalid-rate",     type=float, default=0.05,
                        help="Fraction of records that are invalid/malformed")
    parser.add_argument("--batch-size",       type=int, default=10,
                        help="Records per Kinesis PutRecords call (max 500)")
    parser.add_argument("--dry-run",          action="store_true",
                        help="Print records without sending to Kinesis")
    args = parser.parse_args()

    equipment_pool = EQUIPMENT_CATALOGUE[: min(args.equipment_count, 5)]

    print("\n" + "═" * 70)
    print("  Equipment Telemetry Producer")
    print("═" * 70)
    print(f"  Stream       : {args.stream}")
    print(f"  Equipment    : {[e['id'] for e in equipment_pool]}")
    print(f"  Records      : {args.records}")
    print(f"  Anomaly rate : {args.anomaly_rate:.0%}")
    print(f"  Invalid rate : {args.invalid_rate:.0%}")
    print(f"  Dry-run      : {args.dry_run}")
    print("═" * 70 + "\n")

    client = None if args.dry_run else boto3.client("kinesis", region_name=args.region)

    batch = []
    sent = 0
    anomalies = 0
    invalids = 0

    for i in range(args.records):
        equipment  = random.choice(equipment_pool)
        roll       = random.random()

        if roll < args.invalid_rate:
            record     = generate_invalid_record(equipment)
            is_anomaly = False
            is_invalid = True
            invalids  += 1
        elif roll < args.invalid_rate + args.anomaly_rate:
            record     = generate_anomalous_record(equipment)
            is_anomaly = True
            is_invalid = False
            anomalies += 1
        else:
            record     = generate_normal_record(equipment)
            is_anomaly = False
            is_invalid = False

        print_summary(record, is_anomaly, is_invalid)
        batch.append(record)

        if len(batch) >= args.batch_size or i == args.records - 1:
            if not args.dry_run:
                try:
                    send_batch(client, args.stream, batch)
                    sent += len(batch)
                except ClientError as exc:
                    print(f"\n❌ Kinesis error: {exc}\n")
            else:
                sent += len(batch)
            batch.clear()

        if args.interval > 0:
            time.sleep(args.interval)

    print("\n" + "═" * 70)
    print("  Producer Summary")
    print("═" * 70)
    print(f"  Total sent  : {sent}")
    print(f"  Anomalies   : {anomalies}  ({anomalies/max(sent,1):.0%})")
    print(f"  Invalid     : {invalids}  ({invalids/max(sent,1):.0%})")
    print(f"  Mode        : {'DRY RUN' if args.dry_run else 'LIVE → Kinesis'}")
    print("═" * 70 + "\n")


if __name__ == "__main__":
    main()
