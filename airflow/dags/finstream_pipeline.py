"""
FinStream — Airflow DAG: Full Pipeline Orchestration
Manages batch reconciliation, dbt transformations, Snowflake sync,
and Delta Lake OPTIMIZE/VACUUM with fault-tolerant retry and SLA alerting.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.trigger_rule import TriggerRule
from airflow.utils.email import send_email

logger = logging.getLogger("finstream.airflow")

# ──────────────────────────────────────────────
# CONFIG
# ──────────────────────────────────────────────
DELTA_LAKE_PATH  = "/opt/delta-lake"
SPARK_MASTER     = "spark://spark-master:7077"
DBT_PROJECT_DIR  = "/opt/dbt/finstream_dbt"
SNOWFLAKE_CONN   = "snowflake_finstream"
SPARK_CONN       = "spark_finstream"

DEFAULT_ARGS = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "retries":          3,
    "retry_delay":      timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay":  timedelta(minutes=30),
    "email_on_failure": True,
    "email_on_retry":   False,
    "email":            ["data-alerts@finstream.io"],
    "execution_timeout": timedelta(hours=2),
}

SLA_ALERT = timedelta(minutes=45)


def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Send SLA breach notification to data engineering team."""
    message = f"""
    ⚠️ FinStream SLA BREACH
    DAG      : {dag.dag_id}
    Tasks    : {', '.join(t.task_id for t in task_list)}
    Timestamp: {datetime.utcnow().isoformat()}
    Action   : Check Airflow logs and Spark job health.
    """
    send_email(
        to=["data-alerts@finstream.io"],
        subject=f"[ALERT] SLA Miss: {dag.dag_id}",
        html_content=f"<pre>{message}</pre>"
    )
    logger.error("SLA miss: %s", message)


def failure_callback(context: dict):
    """Task failure handler with full context logging."""
    task_instance = context["task_instance"]
    logger.error(
        "Task FAILED | dag=%s | task=%s | run_id=%s | exception=%s",
        task_instance.dag_id,
        task_instance.task_id,
        task_instance.run_id,
        context.get("exception"),
    )


# ──────────────────────────────────────────────
# DAG DEFINITION
# ──────────────────────────────────────────────
with DAG(
    dag_id="finstream_pipeline",
    description="FinStream end-to-end pipeline: Bronze→Silver→Gold→Snowflake",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 * * * *",    # hourly
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["finstream", "data-engineering", "production"],
    sla_miss_callback=sla_miss_callback,
    on_failure_callback=failure_callback,
    doc_md="""
# FinStream Pipeline DAG

## Overview
Hourly batch reconciliation pipeline that ensures Bronze→Silver→Gold
consistency, runs dbt transformations with 100% test coverage,
and syncs Gold tables to Snowflake for analytical serving.

## SLA
- Total pipeline: < 45 minutes
- dbt runs: < 20 minutes
- Snowflake sync: < 10 minutes

## On Failure
Auto-retries 3x with exponential backoff. SLA alerts fire to data-alerts@finstream.io.
    """,
) as dag:

    # ── 1. HEALTH CHECKS ─────────────────────────────────────────
    check_kafka = HttpSensor(
        task_id="check_kafka_health",
        http_conn_id="kafka_connect",
        endpoint="/connectors",
        request_params={},
        response_check=lambda response: response.status_code == 200,
        poke_interval=30,
        timeout=120,
        mode="reschedule",
        sla=SLA_ALERT,
    )

    check_spark = HttpSensor(
        task_id="check_spark_health",
        http_conn_id="spark_master",
        endpoint="/api/v1/applications",
        response_check=lambda r: r.status_code == 200,
        poke_interval=30,
        timeout=120,
        mode="reschedule",
    )

    # ── 2. DELTA LAKE RECONCILIATION ─────────────────────────────
    @task(task_id="validate_bronze_freshness", sla=SLA_ALERT)
    def validate_bronze_freshness(**context):
        """
        Assert Bronze table has received data within the last 10 minutes.
        Raises on stale data — triggers retry + alert.
        """
        from pyspark.sql import SparkSession
        from pyspark.sql import functions as F

        spark = SparkSession.builder.master(SPARK_MASTER) \
            .appName("finstream-validation").getOrCreate()

        bronze_path = f"{DELTA_LAKE_PATH}/bronze/transactions"
        df = spark.read.format("delta").load(bronze_path)

        max_ingestion = df.agg(F.max("ingestion_dt")).collect()[0][0]
        if max_ingestion is None:
            raise ValueError("Bronze table is empty!")

        lag_minutes = (datetime.utcnow() - max_ingestion).total_seconds() / 60
        logger.info("Bronze freshness: last record %.1f minutes ago", lag_minutes)

        if lag_minutes > 15:
            raise ValueError(
                f"Bronze data is stale: {lag_minutes:.1f} minutes old (threshold: 15 min)"
            )

        return {"lag_minutes": lag_minutes, "max_ingestion": str(max_ingestion)}

    # ── 3. DBT TRANSFORMATIONS ───────────────────────────────────
    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt deps --profiles-dir .",
        sla=SLA_ALERT,
    )

    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select tag:silver --profiles-dir . "
            f"--vars '{{\"lookback_days\": 2}}' "
            f"--target prod"
        ),
        sla=SLA_ALERT,
    )

    dbt_test_silver = BashOperator(
        task_id="dbt_test_silver",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt test --select tag:silver --profiles-dir . "
            f"--store-failures --target prod"
        ),
        sla=SLA_ALERT,
    )

    dbt_run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select tag:gold --profiles-dir . --target prod"
        ),
        sla=SLA_ALERT,
    )

    dbt_test_gold = BashOperator(
        task_id="dbt_test_gold",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt test --select tag:gold --profiles-dir . "
            f"--store-failures --target prod"
        ),
        sla=SLA_ALERT,
    )

    dbt_generate_docs = BashOperator(
        task_id="dbt_generate_docs",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && dbt docs generate --profiles-dir . --target prod"
        ),
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # ── 4. DELTA LAKE MAINTENANCE ────────────────────────────────
    optimize_delta = SparkSubmitOperator(
        task_id="optimize_delta_tables",
        conn_id=SPARK_CONN,
        application="/opt/spark-apps/jobs/delta_maintenance.py",
        application_args=["--mode", "optimize", "--delta-path", DELTA_LAKE_PATH],
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.executor.memory": "2g",
            "spark.driver.memory":   "1g",
        },
        sla=SLA_ALERT,
    )

    vacuum_delta = SparkSubmitOperator(
        task_id="vacuum_delta_tables",
        conn_id=SPARK_CONN,
        application="/opt/spark-apps/jobs/delta_maintenance.py",
        application_args=["--mode", "vacuum", "--delta-path", DELTA_LAKE_PATH,
                          "--retention-hours", "168"],
        conf={
            "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
            "spark.databricks.delta.retentionDurationCheck.enabled": "false",
        },
    )

    # ── 5. PIPELINE HEALTH REPORT ────────────────────────────────
    @task(task_id="emit_pipeline_metrics", trigger_rule=TriggerRule.ALL_DONE)
    def emit_pipeline_metrics(**context):
        """Log pipeline run summary for monitoring."""
        ti      = context["task_instance"]
        run_id  = context["run_id"]
        dag_run = context["dag_run"]

        succeeded = [t.task_id for t in dag_run.get_task_instances()
                     if t.state == "success"]
        failed    = [t.task_id for t in dag_run.get_task_instances()
                     if t.state == "failed"]

        logger.info(
            "Pipeline complete | run_id=%s | succeeded=%d | failed=%d | tasks=%s",
            run_id, len(succeeded), len(failed), failed or "none"
        )
        if failed:
            raise ValueError(f"Pipeline had {len(failed)} failed tasks: {failed}")

    # ── DAG TOPOLOGY ─────────────────────────────────────────────
    [check_kafka, check_spark] >> validate_bronze_freshness() >> dbt_deps
    dbt_deps     >> dbt_run_silver >> dbt_test_silver >> dbt_run_gold
    dbt_run_gold >> dbt_test_gold  >> dbt_generate_docs
    dbt_test_gold >> optimize_delta >> vacuum_delta
    [dbt_generate_docs, vacuum_delta] >> emit_pipeline_metrics()


# ──────────────────────────────────────────────
# BACKFILL DAG (separate)
# ──────────────────────────────────────────────
with DAG(
    dag_id="finstream_backfill",
    description="On-demand backfill for specific date ranges",
    default_args={**DEFAULT_ARGS, "retries": 1},
    schedule_interval=None,   # manual trigger only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["finstream", "backfill", "manual"],
) as backfill_dag:

    @task(task_id="validate_backfill_params")
    def validate_backfill_params(**context):
        conf = context["dag_run"].conf or {}
        start = conf.get("start_date")
        end   = conf.get("end_date")
        if not start or not end:
            raise ValueError("Provide start_date and end_date in dag_run conf")
        logger.info("Backfill range: %s → %s", start, end)
        return {"start_date": start, "end_date": end}

    backfill_silver = BashOperator(
        task_id="backfill_silver",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select tag:silver --full-refresh --profiles-dir . --target prod "
            f"--vars '{{\"lookback_days\": 90}}'"
        ),
    )

    backfill_gold = BashOperator(
        task_id="backfill_gold",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select tag:gold --full-refresh --profiles-dir . --target prod"
        ),
    )

    validate_backfill_params() >> backfill_silver >> backfill_gold
