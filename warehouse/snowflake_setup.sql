-- Snowflake setup for Bronze ingestion and Snowpipe auto-ingest.
-- Assumes Kafka Connect Snowflake Sink writes newline-delimited JSON files to cloud storage.

USE ROLE SYSADMIN;

CREATE DATABASE IF NOT EXISTS FRAUD_DB;
CREATE SCHEMA IF NOT EXISTS FRAUD_DB.RAW;
CREATE SCHEMA IF NOT EXISTS FRAUD_DB.ANALYTICS;

CREATE WAREHOUSE IF NOT EXISTS FRAUD_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    INITIALLY_SUSPENDED = TRUE;

-- Create a JSON file format for staged records.
CREATE OR REPLACE FILE FORMAT FRAUD_DB.RAW.JSON_NDJSON_FORMAT
    TYPE = JSON
    STRIP_OUTER_ARRAY = FALSE;

-- External stage: point to your cloud storage prefix where enriched topic files land.
-- Replace placeholders with your provider specifics and secure credentials.
CREATE OR REPLACE STAGE FRAUD_DB.RAW.ENRICHED_TRANSACTIONS_STAGE
    URL = 's3://<bucket>/fraud/enriched_transactions/'
    FILE_FORMAT = FRAUD_DB.RAW.JSON_NDJSON_FORMAT;

-- Bronze table (raw variant payload + metadata for auditability).
CREATE TABLE IF NOT EXISTS FRAUD_DB.RAW.RAW_TXNS_VARIANT (
    src_file_name STRING,
    src_file_row_number NUMBER,
    ingested_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    payload VARIANT
);

-- Snowpipe to auto-ingest from external stage into Bronze table.
CREATE OR REPLACE PIPE FRAUD_DB.RAW.ENRICHED_TRANSACTIONS_PIPE
    AUTO_INGEST = TRUE
    AS
COPY INTO FRAUD_DB.RAW.RAW_TXNS_VARIANT (src_file_name, src_file_row_number, payload)
FROM (
    SELECT
        METADATA$FILENAME,
        METADATA$FILE_ROW_NUMBER,
        $1
    FROM @FRAUD_DB.RAW.ENRICHED_TRANSACTIONS_STAGE
)
ON_ERROR = CONTINUE;

-- Optional stream for CDC style downstream consumption.
CREATE OR REPLACE STREAM FRAUD_DB.RAW.RAW_TXNS_VARIANT_STREAM
    ON TABLE FRAUD_DB.RAW.RAW_TXNS_VARIANT;
