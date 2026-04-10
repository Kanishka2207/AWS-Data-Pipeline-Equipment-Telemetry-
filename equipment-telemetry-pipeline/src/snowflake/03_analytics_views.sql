-- ============================================================
-- Snowflake Analytics Views & Data Quality Checks
-- Equipment Telemetry Pipeline
-- ============================================================
USE DATABASE EQUIPMENT_TELEMETRY;
USE WAREHOUSE TELEMETRY_WH;
USE SCHEMA ANALYTICS;

-- ── View 1: Real-time equipment health dashboard ──────────────────────────────
CREATE OR REPLACE VIEW ANALYTICS.v_equipment_health AS
WITH latest AS (
    SELECT
        equipment_id,
        equipment_type,
        location,
        event_timestamp,
        temperature_c,
        vibration_mms,
        pressure_psi,
        rpm,
        severity,
        is_anomaly,
        ROW_NUMBER() OVER (PARTITION BY equipment_id ORDER BY event_timestamp DESC) AS rn
    FROM STAGING.equipment_telemetry
)
SELECT
    equipment_id,
    equipment_type,
    location,
    event_timestamp                AS last_reading_at,
    temperature_c                  AS latest_temp_c,
    vibration_mms                  AS latest_vibration,
    pressure_psi                   AS latest_pressure_psi,
    rpm                            AS latest_rpm,
    severity                       AS latest_severity,
    is_anomaly                     AS currently_anomalous,
    TIMEDIFF('minute', event_timestamp, CURRENT_TIMESTAMP()) AS minutes_since_reading,
    CASE
        WHEN severity IN ('CRITICAL')  THEN '🔴 CRITICAL'
        WHEN severity IN ('HIGH')      THEN '🟠 HIGH'
        WHEN severity IN ('MEDIUM')    THEN '🟡 MEDIUM'
        WHEN is_anomaly = FALSE        THEN '🟢 NORMAL'
        ELSE                                '⚪ UNKNOWN'
    END                            AS health_status
FROM latest
WHERE rn = 1;

-- ── View 2: Anomaly trends (last 7 days, hourly buckets) ──────────────────────
CREATE OR REPLACE VIEW ANALYTICS.v_anomaly_trends_7d AS
SELECT
    DATE_TRUNC('hour', event_timestamp)  AS hour_bucket,
    equipment_type,
    severity,
    COUNT(*)                             AS alert_count,
    COUNT(DISTINCT equipment_id)         AS equipment_affected,
    AVG(temperature_c)                   AS avg_temp_at_alert,
    AVG(vibration_mms)                   AS avg_vib_at_alert
FROM STAGING.equipment_telemetry
WHERE is_anomaly = TRUE
  AND event_timestamp >= DATEADD('day', -7, CURRENT_TIMESTAMP())
GROUP BY 1, 2, 3
ORDER BY 1 DESC;

-- ── View 3: Data quality scorecard ────────────────────────────────────────────
CREATE OR REPLACE VIEW ANALYTICS.v_data_quality AS
SELECT
    DATE(event_timestamp)                   AS data_date,
    equipment_id,
    COUNT(*)                                AS total_records,
    SUM(CASE WHEN is_valid = TRUE  THEN 1 ELSE 0 END)  AS valid_records,
    SUM(CASE WHEN is_valid = FALSE THEN 1 ELSE 0 END)  AS invalid_records,
    ROUND(
        SUM(CASE WHEN is_valid = TRUE THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 2
    )                                       AS data_quality_pct,
    SUM(CASE WHEN temperature_c IS NULL THEN 1 ELSE 0 END) AS null_temp_count,
    SUM(CASE WHEN vibration_mms IS NULL THEN 1 ELSE 0 END) AS null_vib_count,
    MIN(event_timestamp)                    AS earliest_record,
    MAX(event_timestamp)                    AS latest_record
FROM STAGING.equipment_telemetry
GROUP BY 1, 2
ORDER BY 1 DESC, 3 DESC;

-- ── View 4: SageMaker-corrected data comparison ───────────────────────────────
CREATE OR REPLACE VIEW ANALYTICS.v_sagemaker_corrections AS
SELECT
    s.record_id,
    s.equipment_id,
    s.event_timestamp,
    s.temperature_c        AS original_temperature,
    m.corrected_temperature,
    s.temperature_c - m.corrected_temperature  AS temp_delta,
    s.vibration_mms        AS original_vibration,
    m.corrected_vibration,
    s.pressure_psi         AS original_pressure,
    m.corrected_pressure,
    m.correction_method,
    m.correction_confidence,
    m.corrected_at
FROM STAGING.equipment_telemetry s
JOIN SAGEMAKER.corrected_telemetry m
  ON  s.record_id    = m.record_id
  AND s.equipment_id = m.equipment_id;

-- ── Quick validation queries ──────────────────────────────────────────────────
-- SELECT * FROM ANALYTICS.v_equipment_health;
-- SELECT * FROM ANALYTICS.v_anomaly_trends_7d LIMIT 20;
-- SELECT * FROM ANALYTICS.v_data_quality ORDER BY data_date DESC;
-- SELECT COUNT(*) FROM STAGING.equipment_telemetry;
-- SELECT severity, COUNT(*) FROM STAGING.equipment_telemetry GROUP BY severity;

-- ── SageMaker output table (populated by data_correction_job.py) ──────────────
USE SCHEMA SAGEMAKER;

CREATE TABLE IF NOT EXISTS SAGEMAKER.corrected_telemetry (
    record_id              VARCHAR(50),
    equipment_id           VARCHAR(50),
    event_timestamp        TIMESTAMP_TZ,
    original_temperature   FLOAT,
    corrected_temperature  FLOAT,
    original_vibration     FLOAT,
    corrected_vibration    FLOAT,
    original_pressure      FLOAT,
    corrected_pressure     FLOAT,
    correction_method      VARCHAR(50),
    correction_confidence  FLOAT,
    is_outlier             BOOLEAN,
    corrected_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'ML-corrected telemetry from SageMaker Processing Job';
