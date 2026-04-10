#!/usr/bin/env python3
"""
SageMaker Processing Job – Equipment Telemetry Data Correction
══════════════════════════════════════════════════════════════
Purpose:
  Read raw telemetry JSON files from S3, detect and correct sensor anomalies
  using statistical methods (IQR fence, z-score, rolling median imputation),
  then write corrected records back to S3 for the Snowflake ELT layer.

Algorithm:
  1. Load all JSON files from /opt/ml/processing/input/raw/
  2. Parse into a Pandas DataFrame
  3. Per equipment_id + sensor column:
     a. Compute IQR fences (Q1 - 1.5*IQR, Q3 + 1.5*IQR)
     b. Flag outliers that exceed thresholds
     c. Replace outliers with rolling-median (window=5) or equipment mean
  4. Compute z-scores for quality audit
  5. Write corrected JSON + QA report to /opt/ml/processing/output/

Local test:
  mkdir -p /tmp/sm/{input/raw,output}
  python data_correction_job.py --local-test

SageMaker invocation (via scripts/04_run_sagemaker.sh):
  aws sagemaker create-processing-job ...
"""

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
import numpy as np
import pandas as pd
from scipy import stats

# ── logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

# ── SageMaker Processing paths ────────────────────────────────────────────────
INPUT_DIR  = Path("/opt/ml/processing/input/raw")
OUTPUT_DIR = Path("/opt/ml/processing/output")

# ── Sensor thresholds (mirrors Lambda anomaly thresholds) ─────────────────────
SENSOR_CONFIG = {
    "temperature": {"min": -40,  "max": 200,  "alarm": 90},
    "vibration":   {"min":   0,  "max":  20,  "alarm":  8.0},
    "pressure":    {"min":   0,  "max": 500,  "alarm": 300},
    "rpm":         {"min":   0,  "max": 10_000, "alarm": None},
}


# ── helpers ───────────────────────────────────────────────────────────────────

def load_telemetry_files(input_dir: Path) -> pd.DataFrame:
    """Load all JSON telemetry files from input directory into a DataFrame."""
    records = []
    files   = list(input_dir.rglob("*.json"))
    logger.info("Found %d JSON files in %s", len(files), input_dir)

    for filepath in files:
        try:
            with open(filepath) as f:
                data = json.load(f)
            if isinstance(data, list):
                records.extend(data)
            else:
                records.append(data)
        except Exception as exc:
            logger.warning("Skipping %s – %s", filepath.name, exc)

    df = pd.DataFrame(records)
    logger.info("Loaded %d records with columns: %s", len(df), list(df.columns))
    return df


def generate_synthetic_data(n: int = 200) -> pd.DataFrame:
    """Generate synthetic telemetry for local testing."""
    import uuid
    equipment_ids = ["EQP-001", "EQP-002", "EQP-003"]
    rng = np.random.default_rng(42)
    rows = []
    for i in range(n):
        eqp = rng.choice(equipment_ids)
        row = {
            "record_id":    str(uuid.uuid4()),
            "equipment_id": eqp,
            "equipment_type": "COMPRESSOR",
            "timestamp":    datetime.now(timezone.utc).isoformat(),
            "temperature":  rng.normal(65, 5),
            "vibration":    rng.normal(3.5, 0.5),
            "pressure":     rng.normal(180, 15),
            "rpm":          rng.normal(3500, 50),
            "status":       "RUNNING",
        }
        # Inject ~15% outliers
        if rng.random() < 0.15:
            col = rng.choice(["temperature", "vibration", "pressure"])
            if col == "temperature":
                row[col] = rng.uniform(95, 130)
            elif col == "vibration":
                row[col] = rng.uniform(8.5, 16)
            else:
                row[col] = rng.uniform(310, 450)
        rows.append(row)
    return pd.DataFrame(rows)


def correct_sensor_column(
    group: pd.DataFrame, col: str
) -> tuple[pd.Series, pd.Series, pd.Series]:
    """
    Correct outliers in `col` using IQR fence + rolling median imputation.
    Returns (corrected_series, is_outlier_series, confidence_series).
    """
    series = group[col].copy().astype(float)

    # IQR fence
    q1, q3  = series.quantile(0.25), series.quantile(0.75)
    iqr     = q3 - q1
    lower   = q1 - 1.5 * iqr
    upper   = q3 + 1.5 * iqr

    is_outlier = (series < lower) | (series > upper)

    # Also flag values beyond physical limits
    cfg = SENSOR_CONFIG.get(col, {})
    if cfg.get("min") is not None:
        is_outlier |= series < cfg["min"]
    if cfg.get("max") is not None:
        is_outlier |= series > cfg["max"]

    # Impute outliers with rolling median (window 5) → fallback to column mean
    corrected = series.copy()
    if is_outlier.any():
        normal_vals = series[~is_outlier]
        rolling_med = series.rolling(window=5, min_periods=1, center=True).median()
        equipment_mean = normal_vals.mean() if len(normal_vals) > 0 else series.mean()

        for idx in series[is_outlier].index:
            roll_val = rolling_med.loc[idx]
            corrected.loc[idx] = roll_val if not np.isnan(roll_val) else equipment_mean

    # Confidence: z-score based (higher z-score → lower confidence in original)
    zscores = np.abs(stats.zscore(series, nan_policy="omit"))
    confidence = np.clip(1.0 - zscores / 6.0, 0.0, 1.0)  # normalize to [0,1]

    return corrected, is_outlier, pd.Series(confidence, index=series.index)


def run_correction(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Apply corrections per equipment, return corrected df + QA stats."""
    sensor_cols = [c for c in ["temperature", "vibration", "pressure", "rpm"]
                   if c in df.columns]

    result_frames = []
    qa_stats      = {}

    for eqp_id, group in df.groupby("equipment_id"):
        group = group.copy().reset_index(drop=True)
        correction_methods = []
        correction_confidences = []
        is_outlier_any = pd.Series(False, index=group.index)

        for col in sensor_cols:
            corrected, is_outlier, confidence = correct_sensor_column(group, col)
            group[f"corrected_{col}"]   = corrected
            group[f"outlier_{col}"]     = is_outlier
            group[f"confidence_{col}"]  = confidence
            is_outlier_any |= is_outlier

            n_out = is_outlier.sum()
            if n_out:
                correction_methods.append(f"IQR+rolling_median({col})")
            logger.info("  EQP=%s  col=%-12s  outliers=%d/%d",
                        eqp_id, col, n_out, len(group))

            qa_stats.setdefault(eqp_id, {})[col] = {
                "total":        len(group),
                "outliers":     int(n_out),
                "outlier_pct":  round(n_out / max(len(group), 1) * 100, 2),
                "mean_before":  round(group[col].mean(), 3),
                "mean_after":   round(corrected.mean(), 3),
            }

        group["is_outlier"]            = is_outlier_any
        group["correction_method"]     = (
            "; ".join(correction_methods) if correction_methods else "NONE"
        )
        group["correction_confidence"] = (
            group[[f"confidence_{c}" for c in sensor_cols]].min(axis=1)
        )
        group["corrected_at"] = datetime.now(timezone.utc).isoformat()

        result_frames.append(group)

    corrected_df = pd.concat(result_frames, ignore_index=True)
    return corrected_df, qa_stats


def write_outputs(corrected_df: pd.DataFrame, qa_stats: dict,
                  output_dir: Path) -> None:
    """Write corrected records and QA report to output directory."""
    output_dir.mkdir(parents=True, exist_ok=True)

    # Corrected telemetry JSON (for Snowflake COPY INTO)
    corrected_path = output_dir / "corrected_telemetry.json"
    # Select only the columns Snowflake needs
    out_cols = [
        "record_id", "equipment_id", "equipment_type", "timestamp",
        "temperature", "corrected_temperature",
        "vibration",   "corrected_vibration",
        "pressure",    "corrected_pressure",
        "rpm",         "corrected_rpm",
        "correction_method", "correction_confidence", "is_outlier", "corrected_at",
    ]
    available = [c for c in out_cols if c in corrected_df.columns]
    corrected_df[available].to_json(
        corrected_path, orient="records", lines=True, default_handler=str
    )
    logger.info("Wrote corrected records → %s  (%d rows)", corrected_path,
                len(corrected_df))

    # QA report JSON
    report = {
        "job_name":       "equipment-data-correction",
        "run_at":         datetime.now(timezone.utc).isoformat(),
        "total_records":  len(corrected_df),
        "total_outliers": int(corrected_df["is_outlier"].sum()),
        "outlier_rate_pct": round(
            corrected_df["is_outlier"].sum() / max(len(corrected_df), 1) * 100, 2
        ),
        "per_equipment":  qa_stats,
    }
    report_path = output_dir / "qa_report.json"
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2, default=str)
    logger.info("Wrote QA report → %s", report_path)
    logger.info("Outlier rate: %.1f%%", report["outlier_rate_pct"])


# ── entry point ───────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="SageMaker Data Correction Job")
    parser.add_argument("--local-test", action="store_true",
                        help="Run with synthetic data (no S3/SageMaker)")
    parser.add_argument("--input-dir",  default=str(INPUT_DIR))
    parser.add_argument("--output-dir", default=str(OUTPUT_DIR))
    args = parser.parse_args()

    input_path  = Path(args.input_dir)
    output_path = Path(args.output_dir)

    logger.info("=" * 60)
    logger.info("SageMaker Data Correction Job – Equipment Telemetry")
    logger.info("=" * 60)
    logger.info("Input  : %s", input_path)
    logger.info("Output : %s", output_path)

    if args.local_test:
        logger.info("LOCAL TEST MODE – generating synthetic data")
        df = generate_synthetic_data(n=200)
    else:
        df = load_telemetry_files(input_path)

    if df.empty:
        logger.warning("No data to process – exiting")
        sys.exit(0)

    logger.info("Processing %d records for %d equipment units",
                len(df), df["equipment_id"].nunique())

    corrected_df, qa_stats = run_correction(df)
    write_outputs(corrected_df, qa_stats, output_path)

    logger.info("Job complete ✓")


if __name__ == "__main__":
    main()
