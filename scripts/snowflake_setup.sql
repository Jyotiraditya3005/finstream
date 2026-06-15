-- ============================================================
-- FinStream Snowflake Setup
-- Provisions database, schemas, warehouse, and RBAC roles
-- Supports sub-second queries on 50M+ row datasets via
-- clustering keys and search optimization
-- ============================================================

USE ROLE ACCOUNTADMIN;

-- ── WAREHOUSE ────────────────────────────────────────────────
CREATE WAREHOUSE IF NOT EXISTS FINSTREAM_WH
    WAREHOUSE_SIZE       = 'X-SMALL'
    AUTO_SUSPEND         = 60
    AUTO_RESUME          = TRUE
    INITIALLY_SUSPENDED  = TRUE
    STATEMENT_TIMEOUT_IN_SECONDS = 300
    COMMENT = 'FinStream analytics warehouse';

CREATE WAREHOUSE IF NOT EXISTS FINSTREAM_DEV_WH
    WAREHOUSE_SIZE       = 'X-SMALL'
    AUTO_SUSPEND         = 60
    AUTO_RESUME          = TRUE
    INITIALLY_SUSPENDED  = TRUE;

-- ── DATABASE & SCHEMAS ───────────────────────────────────────
CREATE DATABASE IF NOT EXISTS FINSTREAM
    DATA_RETENTION_TIME_IN_DAYS = 7
    COMMENT = 'FinStream medallion data lake';

CREATE DATABASE IF NOT EXISTS FINSTREAM_DEV;

USE DATABASE FINSTREAM;

CREATE SCHEMA IF NOT EXISTS BRONZE
    DATA_RETENTION_TIME_IN_DAYS = 3
    COMMENT = 'Raw events from Kafka via Spark';

CREATE SCHEMA IF NOT EXISTS SILVER
    DATA_RETENTION_TIME_IN_DAYS = 7
    COMMENT = 'Cleansed and enriched transactions';

CREATE SCHEMA IF NOT EXISTS GOLD
    DATA_RETENTION_TIME_IN_DAYS = 30
    COMMENT = 'Analytical marts — primary serving layer';

-- ── ROLES ────────────────────────────────────────────────────
CREATE ROLE IF NOT EXISTS FINSTREAM_ADMIN;
CREATE ROLE IF NOT EXISTS FINSTREAM_TRANSFORMER;   -- dbt, Spark writes
CREATE ROLE IF NOT EXISTS FINSTREAM_READER;        -- FastAPI, BI tools (read-only)
CREATE ROLE IF NOT EXISTS FINSTREAM_DEV;           -- dev environment

-- Role hierarchy
GRANT ROLE FINSTREAM_READER      TO ROLE FINSTREAM_TRANSFORMER;
GRANT ROLE FINSTREAM_TRANSFORMER TO ROLE FINSTREAM_ADMIN;

-- ── PRIVILEGE GRANTS ────────────────────────────────────────
GRANT USAGE  ON WAREHOUSE FINSTREAM_WH       TO ROLE FINSTREAM_TRANSFORMER;
GRANT USAGE  ON WAREHOUSE FINSTREAM_WH       TO ROLE FINSTREAM_READER;
GRANT MODIFY ON WAREHOUSE FINSTREAM_WH       TO ROLE FINSTREAM_ADMIN;

GRANT USAGE  ON DATABASE  FINSTREAM          TO ROLE FINSTREAM_TRANSFORMER;
GRANT USAGE  ON DATABASE  FINSTREAM          TO ROLE FINSTREAM_READER;

-- TRANSFORMER: full write on all schemas
GRANT ALL PRIVILEGES ON SCHEMA FINSTREAM.BRONZE  TO ROLE FINSTREAM_TRANSFORMER;
GRANT ALL PRIVILEGES ON SCHEMA FINSTREAM.SILVER  TO ROLE FINSTREAM_TRANSFORMER;
GRANT ALL PRIVILEGES ON SCHEMA FINSTREAM.GOLD    TO ROLE FINSTREAM_TRANSFORMER;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA FINSTREAM.BRONZE TO ROLE FINSTREAM_TRANSFORMER;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA FINSTREAM.SILVER TO ROLE FINSTREAM_TRANSFORMER;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA FINSTREAM.GOLD   TO ROLE FINSTREAM_TRANSFORMER;
GRANT ALL PRIVILEGES ON FUTURE TABLES IN SCHEMA FINSTREAM.BRONZE TO ROLE FINSTREAM_TRANSFORMER;
GRANT ALL PRIVILEGES ON FUTURE TABLES IN SCHEMA FINSTREAM.SILVER TO ROLE FINSTREAM_TRANSFORMER;
GRANT ALL PRIVILEGES ON FUTURE TABLES IN SCHEMA FINSTREAM.GOLD   TO ROLE FINSTREAM_TRANSFORMER;

-- READER: SELECT only on GOLD
GRANT USAGE  ON SCHEMA FINSTREAM.GOLD        TO ROLE FINSTREAM_READER;
GRANT SELECT ON ALL TABLES IN SCHEMA FINSTREAM.GOLD TO ROLE FINSTREAM_READER;
GRANT SELECT ON FUTURE TABLES IN SCHEMA FINSTREAM.GOLD TO ROLE FINSTREAM_READER;

-- ── GOLD TABLES ─────────────────────────────────────────────
USE SCHEMA GOLD;

CREATE TABLE IF NOT EXISTS DAILY_TRANSACTION_SUMMARY (
    summary_id                 VARCHAR(64)  NOT NULL,
    account_id                 VARCHAR(64)  NOT NULL,
    summary_date               DATE         NOT NULL,
    currency                   VARCHAR(3),
    transaction_count          INTEGER,
    total_volume_usd           FLOAT,
    avg_transaction_usd        FLOAT,
    median_transaction_usd     FLOAT,
    max_transaction_usd        FLOAT,
    min_transaction_usd        FLOAT,
    stddev_transaction_usd     FLOAT,
    purchase_count             INTEGER,
    transfer_count             INTEGER,
    withdrawal_count           INTEGER,
    deposit_count              INTEGER,
    purchase_volume_usd        FLOAT,
    transfer_volume_usd        FLOAT,
    online_txn_count           INTEGER,
    pos_txn_count              INTEGER,
    atm_txn_count              INTEGER,
    avg_risk_score             FLOAT,
    max_risk_score             FLOAT,
    elevated_risk_count        INTEGER,
    critical_risk_count        INTEGER,
    elevated_risk_volume_usd   FLOAT,
    completed_count            INTEGER,
    reversed_count             INTEGER,
    pending_count              INTEGER,
    weekend_txn_count          INTEGER,
    business_hours_count       INTEGER,
    unique_merchant_categories INTEGER,
    unique_countries           INTEGER,
    unique_merchants           INTEGER,
    amount_range_usd           FLOAT,
    txn_velocity_per_hour      FLOAT,
    last_silver_load           TIMESTAMP_NTZ,
    gold_loaded_at             TIMESTAMP_NTZ,
    dbt_run_id                 VARCHAR(64),
    PRIMARY KEY (summary_id)
)
CLUSTER BY (summary_date, account_id)  -- sub-second queries on 50M+ rows
DATA_RETENTION_TIME_IN_DAYS = 30
COMMENT = 'Daily transaction summary — primary Gold mart';

-- Enable search optimization for point lookups
ALTER TABLE DAILY_TRANSACTION_SUMMARY ADD SEARCH OPTIMIZATION;

CREATE TABLE IF NOT EXISTS RISK_DASHBOARD (
    account_id              VARCHAR(64)  NOT NULL,
    risk_tier               VARCHAR(10)  NOT NULL,
    avg_composite_score     FLOAT,
    critical_txn_count      INTEGER,
    high_risk_volume_usd    FLOAT,
    last_critical_txn_ts    TIMESTAMP_NTZ,
    assessment_date         DATE,
    PRIMARY KEY (account_id)
)
CLUSTER BY (risk_tier)
COMMENT = 'Real-time risk tier per account';

-- ── RESOURCE MONITORS ────────────────────────────────────────
CREATE OR REPLACE RESOURCE MONITOR FINSTREAM_MONITOR
    WITH CREDIT_QUOTA = 20
    FREQUENCY        = MONTHLY
    START_TIMESTAMP  = IMMEDIATELY
    TRIGGERS
        ON 75  PERCENT DO NOTIFY
        ON 90  PERCENT DO NOTIFY
        ON 100 PERCENT DO SUSPEND;

ALTER WAREHOUSE FINSTREAM_WH SET RESOURCE_MONITOR = FINSTREAM_MONITOR;
