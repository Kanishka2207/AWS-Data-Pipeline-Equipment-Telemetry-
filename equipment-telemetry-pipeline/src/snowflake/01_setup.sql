-- ============================================================
-- Snowflake Setup: Database, Schema, Warehouse, Roles
-- Equipment Telemetry ELT Pipeline
-- ============================================================
-- Run as ACCOUNTADMIN or SYSADMIN

-- 1. Create dedicated warehouse (X-SMALL = cheapest, suspends in 1 min)
CREATE WAREHOUSE IF NOT EXISTS TELEMETRY_WH
    WAREHOUSE_SIZE   = 'X-SMALL'
    AUTO_SUSPEND     = 60           -- suspend after 60 seconds idle
    AUTO_RESUME      = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT          = 'Warehouse for equipment telemetry ELT pipeline';

-- 2. Create database and schemas
CREATE DATABASE IF NOT EXISTS EQUIPMENT_TELEMETRY
    COMMENT = 'End-to-end equipment telemetry pipeline';

USE DATABASE EQUIPMENT_TELEMETRY;

CREATE SCHEMA IF NOT EXISTS RAW
    COMMENT = 'Raw ingest layer – S3 staged JSON';

CREATE SCHEMA IF NOT EXISTS STAGING
    COMMENT = 'Cleaned and validated telemetry data';

CREATE SCHEMA IF NOT EXISTS ANALYTICS
    COMMENT = 'Business-ready aggregations and KPIs';

CREATE SCHEMA IF NOT EXISTS SAGEMAKER
    COMMENT = 'ML-corrected data from SageMaker processing job';

-- 3. Create role for pipeline operations
CREATE ROLE IF NOT EXISTS TELEMETRY_PIPELINE_ROLE;

GRANT USAGE                       ON WAREHOUSE TELEMETRY_WH           TO ROLE TELEMETRY_PIPELINE_ROLE;
GRANT USAGE                       ON DATABASE  EQUIPMENT_TELEMETRY     TO ROLE TELEMETRY_PIPELINE_ROLE;
GRANT USAGE, CREATE TABLE,
      CREATE VIEW, CREATE STAGE,
      CREATE TASK, CREATE PIPE    ON SCHEMA EQUIPMENT_TELEMETRY.RAW      TO ROLE TELEMETRY_PIPELINE_ROLE;
GRANT USAGE, CREATE TABLE,
      CREATE VIEW                 ON SCHEMA EQUIPMENT_TELEMETRY.STAGING   TO ROLE TELEMETRY_PIPELINE_ROLE;
GRANT USAGE, CREATE TABLE,
      CREATE VIEW                 ON SCHEMA EQUIPMENT_TELEMETRY.ANALYTICS TO ROLE TELEMETRY_PIPELINE_ROLE;
GRANT USAGE, CREATE TABLE,
      CREATE VIEW                 ON SCHEMA EQUIPMENT_TELEMETRY.SAGEMAKER TO ROLE TELEMETRY_PIPELINE_ROLE;

-- Grant role to current user (replace YOUR_USER with your Snowflake username)
-- GRANT ROLE TELEMETRY_PIPELINE_ROLE TO USER YOUR_USER;

-- Use the warehouse for the rest of this session
USE WAREHOUSE TELEMETRY_WH;
USE SCHEMA EQUIPMENT_TELEMETRY.RAW;

-- ============================================================
-- 4. S3 External Stage (update with your actual bucket + IAM role ARN)
-- ============================================================
-- First, create a Snowflake storage integration in AWS:
--   See: https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration

-- CREATE STORAGE INTEGRATION IF NOT EXISTS s3_equipment_telemetry_integration
--     TYPE                    = EXTERNAL_STAGE
--     STORAGE_PROVIDER        = 'S3'
--     ENABLED                 = TRUE
--     STORAGE_AWS_ROLE_ARN    = 'arn:aws:iam::YOUR_ACCOUNT_ID:role/SnowflakeS3Role'
--     STORAGE_ALLOWED_LOCATIONS = ('s3://equipment-telemetry-raw-YOUR_ACCOUNT-us-east-1/raw/');

-- DESC INTEGRATION s3_equipment_telemetry_integration;
-- ^ Copy STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID
-- ^ Trust those in your IAM role's trust policy

-- Create external stage pointing to S3
CREATE STAGE IF NOT EXISTS RAW.equipment_telemetry_stage
    -- STORAGE_INTEGRATION = s3_equipment_telemetry_integration
    URL               = 's3://equipment-telemetry-raw-REPLACE_ACCOUNT-us-east-1/raw/'
    FILE_FORMAT       = (
        TYPE                 = JSON
        STRIP_OUTER_ARRAY    = FALSE
        IGNORE_UTF8_ERRORS   = TRUE
        NULL_IF              = ('null', 'NULL', '')
    )
    COMMENT = 'External stage for raw telemetry JSON files from Lambda';

-- Verify stage files are visible
-- LIST @RAW.equipment_telemetry_stage;

-- ============================================================
-- 5. Raw ingest table (semi-structured)
-- ============================================================
CREATE TABLE IF NOT EXISTS RAW.equipment_telemetry_raw (
    raw_data        VARIANT,
    file_name       VARCHAR(500),
    load_timestamp  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'Raw JSON telemetry records loaded from S3 stage';

-- ============================================================
-- 6. File format for COPY INTO
-- ============================================================
CREATE FILE FORMAT IF NOT EXISTS RAW.json_format
    TYPE                 = JSON
    STRIP_OUTER_ARRAY    = FALSE
    IGNORE_UTF8_ERRORS   = TRUE;
