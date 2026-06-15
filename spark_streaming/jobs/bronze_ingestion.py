"""
FinStream — Spark Structured Streaming: Kafka → Bronze Delta Lake
Achieves sub-5s end-to-end latency with 2-second microbatch trigger,
schema enforcement, DLQ write-back to Kafka, and Delta ACID guarantees.
"""
import logging
import os
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, TimestampType,
)

logger = logging.getLogger("finstream.bronze_ingestion")

KAFKA_BOOTSTRAP    = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
DELTA_LAKE_PATH    = os.getenv("DELTA_LAKE_PATH", "/opt/delta-lake")
CHECKPOINT_PATH    = f"{DELTA_LAKE_PATH}/checkpoints"
BRONZE_PATH        = f"{DELTA_LAKE_PATH}/bronze"
TOPIC_TRANSACTIONS = "finstream.transactions.raw"
DLQ_TOPIC          = "finstream.transactions.raw.dlq"

TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",    StringType(),  nullable=False),
    StructField("user_id",           StringType(),  nullable=False),
    StructField("account_id",        StringType(),  nullable=False),
    StructField("merchant_id",       StringType(),  nullable=False),
    StructField("amount",            DoubleType(),  nullable=False),
    StructField("currency",          StringType(),  nullable=False),
    StructField("transaction_type",  StringType(),  nullable=False),
    StructField("channel",           StringType(),  nullable=False),
    StructField("status",            StringType(),  nullable=False),
    StructField("merchant_category", StringType(),  nullable=True),
    StructField("country_code",      StringType(),  nullable=True),
    StructField("ip_address",        StringType(),  nullable=True),
    StructField("device_fingerprint",StringType(),  nullable=True),
    StructField("risk_score",        DoubleType(),  nullable=True),
    StructField("event_timestamp",   LongType(),    nullable=False),
    StructField("kafka_ingestion_ts",LongType(),    nullable=False),
    StructField("schema_version",    StringType(),  nullable=True),
])


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("FinStream-BronzeIngestion")
        .master(os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "io.delta:delta-core_2.12:2.4.0,"
                "org.apache.spark:spark-avro_2.12:3.5.0")
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_TRANSACTIONS)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 50000)
        .option("kafka.group.id", "finstream-spark-bronze")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_and_validate(raw_df):
    parsed = raw_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("offset").alias("kafka_offset"),
        F.col("partition").alias("kafka_partition"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(F.col("value").cast("string"), TRANSACTION_SCHEMA).alias("data")
    ).select("kafka_key", "kafka_offset", "kafka_partition", "kafka_timestamp", "data.*")

    enriched = parsed.withColumns({
        "ingestion_dt":      F.current_timestamp(),
        "processing_date":   F.to_date(F.current_timestamp()),
        "event_ts":          (F.col("event_timestamp") / 1000).cast(TimestampType()),
        "e2e_latency_ms":    (F.unix_timestamp(F.current_timestamp()) * 1000
                              - F.col("kafka_ingestion_ts")),
        "is_valid":          (
            F.col("transaction_id").isNotNull() &
            F.col("amount").isNotNull() &
            (F.col("amount") > 0) &
            F.col("user_id").isNotNull() &
            F.col("event_timestamp").isNotNull()
        ),
        "_source_topic":     F.lit(TOPIC_TRANSACTIONS),
        "_schema_version":   F.col("schema_version"),
    })
    return enriched


def write_bronze(df, batch_id: int):
    """
    Write valid records to Bronze Delta Lake.
    Route invalid records to Kafka DLQ topic for reprocessing.
    """
    valid_df   = df.filter(F.col("is_valid"))
    invalid_df = df.filter(~F.col("is_valid"))

    # ── Write valid to Bronze Delta ───────────────────────────────
    (
        valid_df.drop("is_valid")
        .write
        .format("delta")
        .mode("append")
        .partitionBy("processing_date")
        .option("mergeSchema", "true")
        .save(f"{BRONZE_PATH}/transactions")
    )

    # ── Write invalid records to Kafka DLQ ───────────────────────
    # Production DLQ: actual Kafka write-back so downstream teams can reprocess
    dlq_count = invalid_df.count()
    if dlq_count > 0:
        (
            invalid_df
            .withColumn("dlq_reason",   F.lit("schema_validation_failed"))
            .withColumn("dlq_ts",       F.current_timestamp())
            .withColumn("dlq_batch_id", F.lit(batch_id))
            # Serialise to JSON for Kafka
            .select(
                F.col("transaction_id").alias("key"),
                F.to_json(F.struct("*")).alias("value")
            )
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("topic", DLQ_TOPIC)
            .save()
        )
        logger.warning("Batch %d | DLQ records=%d written to %s",
                       batch_id, dlq_count, DLQ_TOPIC)

    # ── Also persist DLQ to Delta for audit trail ─────────────────
    if dlq_count > 0:
        (
            invalid_df
            .withColumn("dlq_reason",   F.lit("schema_validation_failed"))
            .withColumn("dlq_ts",       F.current_timestamp())
            .write
            .format("delta")
            .mode("append")
            .save(f"{BRONZE_PATH}/transactions_dlq")
        )

    # ── Latency metrics ───────────────────────────────────────────
    stats = valid_df.agg(
        F.count("*").alias("count"),
        F.avg("e2e_latency_ms").alias("avg_ms"),
        F.max("e2e_latency_ms").alias("max_ms"),
        F.percentile_approx("e2e_latency_ms", 0.95).alias("p95_ms"),
    ).collect()

    if stats:
        s = stats[0]
        logger.info(
            "Batch %d | valid=%d | dlq=%d | avg_latency=%.0fms | p95=%.0fms | max=%.0fms",
            batch_id, s["count"], dlq_count,
            s["avg_ms"] or 0, s["p95_ms"] or 0, s["max_ms"] or 0,
        )


def run_bronze_ingestion():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Starting FinStream Bronze Ingestion")

    _init_delta_tables(spark)

    raw_df   = read_kafka_stream(spark)
    enriched = parse_and_validate(raw_df)

    query = (
        enriched.writeStream
        .foreachBatch(write_bronze)
        .trigger(processingTime="2 seconds")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/bronze_transactions")
        .outputMode("append")
        .queryName("bronze-transactions-ingestion")
        .start()
    )

    logger.info("Bronze streaming query started | id=%s", query.id)
    query.awaitTermination()


def _init_delta_tables(spark: SparkSession):
    from delta.tables import DeltaTable
    bronze_path = f"{BRONZE_PATH}/transactions"
    if not DeltaTable.isDeltaTable(spark, bronze_path):
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS delta.`{bronze_path}`
            USING DELTA
            PARTITIONED BY (processing_date)
            LOCATION '{bronze_path}'
            TBLPROPERTIES (
                'delta.enableChangeDataFeed' = 'true',
                'delta.minReaderVersion'     = '1',
                'delta.minWriterVersion'     = '2'
            )
        """)
        logger.info("Bronze Delta table initialised: %s", bronze_path)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    run_bronze_ingestion()
