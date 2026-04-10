-- ============================================================
-- Snowflake ELT Pipeline: Raw → Staging → Analytics
-- Equipment Telemetry Pipeline
-- ============================================================
USE DATABASE EQUIPMENT_TELEMETRY;
USE WAREHOUSE TELEMETRY_WH;

-- ============================================================
-- STEP 1: EXTRACT – Load from S3 stage into RAW table
-- ============================================================
USE SCHEMA RAW;

-- COPY INTO from external stage (run manually or via Snowpipe/Task)
COPY INTO RAW.equipment_telemetry_raw (raw_data, file_name)
FROM (
    SELECT
        $1,
        METADATA$FILENAME
    FROM @RAW.equipment_telemetry_stage
)
FILE_FORMAT     = (FORMAT_NAME = 'RAW.json_format')
ON_ERROR        = CONTINUE    -- skip bad files, log errors
PURGE           = FALSE       -- keep files in S3 after load
FORCE           = FALSE;      -- skip already-loaded files

-- Check load history
-- SELECT * FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
--     TABLE_NAME   => 'EQUIPMENT_TELEMETRY_RAW',
--     START_TIME   => DATEADD('hour', -1, CURRENT_TIMESTAMP())
-- ));

-- ============================================================
-- STEP 2: TRANSFORM – Parse JSON into typed columns (STAGING)
-- ============================================================
USE SCHEMA STAGING;

CREATE TABLE IF NOT EXISTS STAGING.equipment_telemetry (
    record_id         VARCHAR(50),
    equipment_id      VARCHAR(50)     NOT NULL,
    equipment_type    VARCHAR(50),
    location          VARCHAR(100),
    firmware_version  VARCHAR(20),
    event_timestamp   TIMESTAMP_TZ,
    temperature_c     FLOAT,
    vibration_mms     FLOAT,
    pressure_psi      FLOAT,
    rpm               FLOAT,
    status            VARCHAR(20),
    is_anomaly        BOOLEAN,
    is_valid          BOOLEAN,
    severity          VARCHAR(20),
    s3_partition_dt   DATE,
    load_timestamp    TIMESTAMP_NTZ   DEFAULT CURRENT_TIMESTAMP(),
    source_file       VARCHAR(500)
)
CLUSTER BY (equipment_id, s3_partition_dt)
COMMENT = 'Typed, validated telemetry records – staging layer';

-- Incremental merge from RAW → STAGING
MERGE INTO STAGING.equipment_telemetry AS tgt
USING (
    SELECT
        raw_data:record_id::VARCHAR(50)     AS record_id,
        raw_data:equipment_id::VARCHAR(50)  AS equipment_id,
        raw_data:equipment_type::VARCHAR    AS equipment_type,
        raw_data:location::VARCHAR          AS location,
        raw_data:firmware_version::VARCHAR  AS firmware_version,
        raw_data:timestamp::TIMESTAMP_TZ    AS event_timestamp,
        raw_data:temperature::FLOAT         AS temperature_c,
        raw_data:vibration::FLOAT           AS vibration_mms,
        raw_data:pressure::FLOAT            AS pressure_psi,
        raw_data:rpm::FLOAT                 AS rpm,
        raw_data:status::VARCHAR            AS status,
        CASE WHEN raw_data:is_anomaly::VARCHAR = 'true'
             THEN TRUE ELSE FALSE END       AS is_anomaly,
        CASE WHEN raw_data:is_valid::BOOLEAN IS NULL
             THEN TRUE
             ELSE raw_data:is_valid::BOOLEAN
        END                                 AS is_valid,
        raw_data:severity::VARCHAR          AS severity,
        raw_data:timestamp::DATE            AS s3_partition_dt,
        file_name                           AS source_file
    FROM RAW.equipment_telemetry_raw
    WHERE raw_data:equipment_id IS NOT NULL
      AND raw_data:timestamp IS NOT NULL
) AS src
ON  tgt.record_id    = src.record_id
AND tgt.equipment_id = src.equipment_id
WHEN MATCHED THEN UPDATE SET
    tgt.temperature_c  = src.temperature_c,
    tgt.vibration_mms  = src.vibration_mms,
    tgt.pressure_psi   = src.pressure_psi,
    tgt.is_anomaly     = src.is_anomaly,
    tgt.severity       = src.severity,
    tgt.load_timestamp = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    record_id, equipment_id, equipment_type, location, firmware_version,
    event_timestamp, temperature_c, vibration_mms, pressure_psi, rpm,
    status, is_anomaly, is_valid, severity, s3_partition_dt, source_file
) VALUES (
    src.record_id, src.equipment_id, src.equipment_type, src.location,
    src.firmware_version, src.event_timestamp, src.temperature_c,
    src.vibration_mms, src.pressure_psi, src.rpm, src.status,
    src.is_anomaly, src.is_valid, src.severity, src.s3_partition_dt,
    src.source_file
);

-- ============================================================
-- STEP 3: LOAD – Equipment reference (lookup table)
-- ============================================================
CREATE TABLE IF NOT EXISTS STAGING.equipment_registry (
    equipment_id    VARCHAR(50)  PRIMARY KEY,
    equipment_type  VARCHAR(50)  NOT NULL,
    location        VARCHAR(100),
    install_date    DATE,
    status          VARCHAR(20)  DEFAULT 'ACTIVE',
    updated_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Equipment master registry – source of truth';

INSERT INTO STAGING.equipment_registry (equipment_id, equipment_type, location, install_date)
SELECT DISTINCT
    equipment_id,
    equipment_type,
    location,
    CURRENT_DATE()
FROM STAGING.equipment_telemetry
WHERE equipment_id NOT IN (SELECT equipment_id FROM STAGING.equipment_registry)
  AND equipment_id IS NOT NULL;

-- ============================================================
-- STEP 4: ANALYTICS – Aggregate KPI tables
-- ============================================================
USE SCHEMA ANALYTICS;

-- Hourly aggregations per equipment
CREATE OR REPLACE TABLE ANALYTICS.equipment_hourly_metrics AS
SELECT
    equipment_id,
    equipment_type,
    DATE_TRUNC('hour', event_timestamp)  AS metric_hour,
    COUNT(*)                             AS record_count,
    AVG(temperature_c)                   AS avg_temp_c,
    MAX(temperature_c)                   AS max_temp_c,
    MIN(temperature_c)                   AS min_temp_c,
    STDDEV(temperature_c)                AS stddev_temp,
    AVG(vibration_mms)                   AS avg_vibration,
    MAX(vibration_mms)                   AS max_vibration,
    AVG(pressure_psi)                    AS avg_pressure,
    MAX(pressure_psi)                    AS max_pressure,
    AVG(rpm)                             AS avg_rpm,
    SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END)  AS anomaly_count,
    SUM(CASE WHEN NOT is_valid THEN 1 ELSE 0 END) AS invalid_count,
    ROUND(
        SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0),
        2
    )                                    AS anomaly_rate_pct
FROM STAGING.equipment_telemetry
WHERE event_timestamp >= DATEADD('day', -7, CURRENT_TIMESTAMP())
GROUP BY 1, 2, 3;

-- Anomaly summary by severity
CREATE OR REPLACE TABLE ANALYTICS.anomaly_summary AS
SELECT
    equipment_id,
    equipment_type,
    severity,
    DATE(event_timestamp)                AS alert_date,
    COUNT(*)                             AS alert_count,
    MAX(temperature_c)                   AS peak_temp,
    MAX(vibration_mms)                   AS peak_vibration,
    MAX(pressure_psi)                    AS peak_pressure
FROM STAGING.equipment_telemetry
WHERE is_anomaly = TRUE
GROUP BY 1, 2, 3, 4;

-- ============================================================
-- STEP 5: Automated ELT Task (runs every 15 minutes)
-- ============================================================
CREATE OR REPLACE TASK RAW.refresh_staging_task
    WAREHOUSE = TELEMETRY_WH
    SCHEDULE  = '15 MINUTE'
    COMMENT   = 'Incremental ELT: RAW → STAGING every 15 min'
AS
BEGIN
    -- Load new files from S3
    COPY INTO RAW.equipment_telemetry_raw (raw_data, file_name)
    FROM (SELECT $1, METADATA$FILENAME FROM @RAW.equipment_telemetry_stage)
    FILE_FORMAT = (FORMAT_NAME = 'RAW.json_format')
    ON_ERROR    = CONTINUE
    FORCE       = FALSE;

    -- Transform to staging
    MERGE INTO STAGING.equipment_telemetry AS tgt
    USING (
        SELECT
            raw_data:record_id::VARCHAR      AS record_id,
            raw_data:equipment_id::VARCHAR   AS equipment_id,
            raw_data:equipment_type::VARCHAR AS equipment_type,
            raw_data:location::VARCHAR       AS location,
            raw_data:firmware_version::VARCHAR AS firmware_version,
            raw_data:timestamp::TIMESTAMP_TZ AS event_timestamp,
            raw_data:temperature::FLOAT      AS temperature_c,
            raw_data:vibration::FLOAT        AS vibration_mms,
            raw_data:pressure::FLOAT         AS pressure_psi,
            raw_data:rpm::FLOAT              AS rpm,
            raw_data:status::VARCHAR         AS status,
            CASE WHEN raw_data:is_anomaly::VARCHAR = 'true'
                 THEN TRUE ELSE FALSE END    AS is_anomaly,
            raw_data:severity::VARCHAR       AS severity,
            raw_data:timestamp::DATE         AS s3_partition_dt,
            file_name                        AS source_file
        FROM RAW.equipment_telemetry_raw
        WHERE load_timestamp >= DATEADD('minute', -20, CURRENT_TIMESTAMP())
          AND raw_data:equipment_id IS NOT NULL
    ) AS src
    ON  tgt.record_id = src.record_id AND tgt.equipment_id = src.equipment_id
    WHEN NOT MATCHED THEN INSERT (
        record_id, equipment_id, equipment_type, location, firmware_version,
        event_timestamp, temperature_c, vibration_mms, pressure_psi, rpm,
        status, is_anomaly, severity, s3_partition_dt, source_file
    ) VALUES (
        src.record_id, src.equipment_id, src.equipment_type, src.location,
        src.firmware_version, src.event_timestamp, src.temperature_c,
        src.vibration_mms, src.pressure_psi, src.rpm, src.status,
        src.is_anomaly, src.severity, src.s3_partition_dt, src.source_file
    );
END;

-- Resume the task to activate the schedule
ALTER TASK RAW.refresh_staging_task RESUME;
