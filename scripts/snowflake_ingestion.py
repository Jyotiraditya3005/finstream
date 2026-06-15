"""
FinStream — Snowflake Ingestion Pipeline
Three strategies for Delta Lake → Snowflake data movement:
  1. Snowpipe (continuous, event-driven via S3 notifications)
  2. COPY INTO (batch, triggered by Airflow)
  3. Spark Snowflake Connector (direct write from Silver/Gold Spark jobs)

Interviewers ask: "How did data move from Delta Lake to Snowflake?"
This file answers that definitively.
"""
import logging
import os
from datetime import datetime

import snowflake.connector

logger = logging.getLogger("finstream.snowflake_ingestion")

SNOWFLAKE_CONFIG = {
    "account":   os.getenv("SNOWFLAKE_ACCOUNT"),
    "user":      os.getenv("SNOWFLAKE_USER"),
    "password":  os.getenv("SNOWFLAKE_PASSWORD"),
    "database":  "FINSTREAM",
    "warehouse": "FINSTREAM_WH",
    "role":      "FINSTREAM_TRANSFORMER",
}

S3_STAGE_PATH    = os.getenv("S3_STAGE_PATH", "s3://finstream-datalake/delta/silver/")
DELTA_LAKE_PATH  = os.getenv("DELTA_LAKE_PATH", "/opt/delta-lake")


# ══════════════════════════════════════════════════════════════
# STRATEGY 1: SNOWPIPE (continuous, event-driven)
# Best for: near-real-time loads, S3-backed Delta Lake
# ══════════════════════════════════════════════════════════════
SNOWPIPE_SETUP_SQL = """
-- ── Stage (points to S3 Delta Lake export path) ──────────────
CREATE OR REPLACE STAGE FINSTREAM.SILVER.FINSTREAM_STAGE
    URL = '{s3_path}'
    CREDENTIALS = (
        AWS_KEY_ID     = '{{{{env_var("AWS_ACCESS_KEY_ID")}}}}'
        AWS_SECRET_KEY = '{{{{env_var("AWS_SECRET_ACCESS_KEY")}}}}'
    )
    FILE_FORMAT = (
        TYPE             = 'PARQUET'
        SNAPPY_COMPRESSION = TRUE
    )
    COMMENT = 'Delta Lake Silver export — partitioned by processing_date';

-- ── Snowpipe: auto-ingest on S3 PUT event ────────────────────
CREATE OR REPLACE PIPE FINSTREAM.SILVER.TRANSACTIONS_PIPE
    AUTO_INGEST = TRUE
    COMMENT     = 'Continuously loads Silver transactions into Snowflake'
AS
COPY INTO FINSTREAM.SILVER.SILVER_TRANSACTIONS
FROM (
    SELECT
        $1:transaction_id::VARCHAR       AS transaction_id,
        $1:user_id::VARCHAR              AS user_id,
        $1:account_id::VARCHAR           AS account_id,
        $1:merchant_id::VARCHAR          AS merchant_id,
        $1:amount::FLOAT                 AS amount,
        $1:currency::VARCHAR             AS currency,
        $1:amount_usd::FLOAT             AS amount_usd,
        $1:fx_rate_to_usd::FLOAT         AS fx_rate_to_usd,
        $1:transaction_type::VARCHAR     AS transaction_type,
        $1:channel::VARCHAR              AS channel,
        $1:status::VARCHAR               AS status,
        $1:merchant_category::VARCHAR    AS merchant_category,
        $1:composite_risk_score::FLOAT   AS composite_risk_score,
        $1:risk_tier::VARCHAR            AS risk_tier,
        $1:country_code::VARCHAR         AS country_code,
        $1:amount_tier::VARCHAR          AS amount_tier,
        $1:event_ts::TIMESTAMP_NTZ       AS event_ts,
        $1:processing_date::DATE         AS processing_date,
        $1:silver_loaded_at::TIMESTAMP_NTZ AS silver_loaded_at,
        CURRENT_TIMESTAMP()              AS snowflake_loaded_at,
        METADATA$FILENAME                AS source_file
    FROM @FINSTREAM.SILVER.FINSTREAM_STAGE
)
FILE_FORMAT = (TYPE = 'PARQUET' SNAPPY_COMPRESSION = TRUE)
ON_ERROR    = 'CONTINUE'
PURGE       = FALSE;

-- ── Get the SQS ARN to configure S3 event notifications ──────
-- Run this after creating the pipe:
-- SELECT SYSTEM$PIPE_STATUS('FINSTREAM.SILVER.TRANSACTIONS_PIPE');
""".format(s3_path=S3_STAGE_PATH)


# ══════════════════════════════════════════════════════════════
# STRATEGY 2: COPY INTO (batch, Airflow-triggered)
# Best for: scheduled hourly loads from local/NFS Delta Lake
# ══════════════════════════════════════════════════════════════
def copy_into_snowflake(
    processing_date: str = None,
    table: str = "SILVER.SILVER_TRANSACTIONS",
):
    """
    Batch COPY INTO from Snowflake internal stage.
    Called by Airflow DAG after dbt Silver run completes.
    """
    if processing_date is None:
        processing_date = datetime.utcnow().strftime("%Y-%m-%d")

    conn   = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
    cursor = conn.cursor()

    try:
        # PUT parquet files to internal stage
        stage_path = f"@FINSTREAM.SILVER.%{table.split('.')[-1]}"
        local_path = f"{DELTA_LAKE_PATH}/silver/transactions/processing_date={processing_date}/*.parquet"

        logger.info("Staging files: %s → %s", local_path, stage_path)
        cursor.execute(f"PUT file://{local_path} {stage_path} AUTO_COMPRESS=FALSE OVERWRITE=TRUE")

        # COPY INTO with deduplication via MERGE
        merge_sql = f"""
            MERGE INTO FINSTREAM.{table} AS target
            USING (
                SELECT
                    $1:transaction_id::VARCHAR     AS transaction_id,
                    $1:user_id::VARCHAR            AS user_id,
                    $1:account_id::VARCHAR         AS account_id,
                    $1:amount_usd::FLOAT           AS amount_usd,
                    $1:composite_risk_score::FLOAT AS composite_risk_score,
                    $1:risk_tier::VARCHAR          AS risk_tier,
                    $1:processing_date::DATE       AS processing_date,
                    $1:silver_loaded_at::TIMESTAMP_NTZ AS silver_loaded_at,
                    CURRENT_TIMESTAMP()            AS snowflake_loaded_at
                FROM {stage_path}
                    (FILE_FORMAT => 'FINSTREAM.SILVER.PARQUET_FORMAT')
            ) AS source
            ON target.transaction_id = source.transaction_id
            WHEN MATCHED AND source.silver_loaded_at > target.silver_loaded_at THEN
                UPDATE SET
                    composite_risk_score = source.composite_risk_score,
                    risk_tier            = source.risk_tier,
                    snowflake_loaded_at  = source.snowflake_loaded_at
            WHEN NOT MATCHED THEN
                INSERT (transaction_id, user_id, account_id, amount_usd,
                        composite_risk_score, risk_tier, processing_date,
                        silver_loaded_at, snowflake_loaded_at)
                VALUES (source.transaction_id, source.user_id, source.account_id,
                        source.amount_usd, source.composite_risk_score, source.risk_tier,
                        source.processing_date, source.silver_loaded_at, source.snowflake_loaded_at)
        """
        cursor.execute(merge_sql)
        rows_loaded = cursor.fetchone()
        logger.info("COPY INTO complete | date=%s | result=%s", processing_date, rows_loaded)
        return rows_loaded

    except Exception as e:
        logger.error("Snowflake ingestion failed: %s", e)
        raise
    finally:
        cursor.close()
        conn.close()


# ══════════════════════════════════════════════════════════════
# STRATEGY 3: SPARK SNOWFLAKE CONNECTOR (direct write)
# Best for: large-scale Gold layer writes from Spark jobs
# ══════════════════════════════════════════════════════════════
def write_gold_via_spark_connector():
    """
    Direct Spark → Snowflake write using the official Snowflake connector.
    Used for Gold layer aggregations (too large for PUT/COPY approach).

    Add to spark-submit:
    --packages net.snowflake:spark-snowflake_2.12:2.12.0-spark_3.3
    """
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("FinStream-SnowflakeGoldWriter") \
        .config("spark.jars.packages",
                "net.snowflake:spark-snowflake_2.12:2.12.0-spark_3.3,"
                "net.snowflake:snowflake-jdbc:3.13.30") \
        .getOrCreate()

    snowflake_options = {
        "sfURL":       f"{os.getenv('SNOWFLAKE_ACCOUNT')}.snowflakecomputing.com",
        "sfUser":      os.getenv("SNOWFLAKE_USER"),
        "sfPassword":  os.getenv("SNOWFLAKE_PASSWORD"),
        "sfDatabase":  "FINSTREAM",
        "sfSchema":    "GOLD",
        "sfWarehouse": "FINSTREAM_WH",
        "sfRole":      "FINSTREAM_TRANSFORMER",
        "query_tag":   "finstream-spark-gold-writer",
    }

    # Read Gold Delta table
    gold_df = spark.read \
        .format("delta") \
        .load(f"{DELTA_LAKE_PATH}/gold/daily_transaction_summary")

    logger.info("Writing Gold layer to Snowflake | rows=%d", gold_df.count())

    # Write to Snowflake — uses bulk COPY internally for performance
    gold_df.write \
        .format("net.snowflake.spark.snowflake") \
        .options(**snowflake_options) \
        .option("dbtable", "DAILY_TRANSACTION_SUMMARY") \
        .mode("overwrite") \
        .save()

    logger.info("Gold layer write to Snowflake complete")
    spark.stop()


# ══════════════════════════════════════════════════════════════
# SNOWFLAKE MONITORING QUERIES
# ══════════════════════════════════════════════════════════════
MONITORING_QUERIES = {
    "pipe_status": """
        SELECT SYSTEM$PIPE_STATUS('FINSTREAM.SILVER.TRANSACTIONS_PIPE')
    """,
    "load_history": """
        SELECT
            table_name,
            last_load_time,
            row_count,
            row_parsed,
            first_error_message
        FROM information_schema.load_history
        WHERE schema_name = 'SILVER'
          AND last_load_time >= DATEADD('hour', -1, CURRENT_TIMESTAMP())
        ORDER BY last_load_time DESC
    """,
    "query_performance": """
        SELECT
            query_text,
            total_elapsed_time / 1000 AS elapsed_sec,
            rows_produced,
            bytes_scanned / 1e9       AS gb_scanned,
            partitions_scanned,
            partitions_total
        FROM snowflake.account_usage.query_history
        WHERE database_name = 'FINSTREAM'
          AND start_time >= DATEADD('hour', -1, CURRENT_TIMESTAMP())
        ORDER BY total_elapsed_time DESC
        LIMIT 20
    """,
}


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="FinStream Snowflake Ingestion")
    parser.add_argument("--strategy", choices=["copy-into", "spark", "setup-pipe"],
                        default="copy-into")
    parser.add_argument("--date", default=None)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    if args.strategy == "copy-into":
        copy_into_snowflake(processing_date=args.date)
    elif args.strategy == "spark":
        write_gold_via_spark_connector()
    elif args.strategy == "setup-pipe":
        print("Run this SQL in Snowflake to set up Snowpipe:")
        print(SNOWPIPE_SETUP_SQL)
