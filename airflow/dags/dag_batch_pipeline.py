"""
dag_batch_pipeline.py
Daily batch pipeline: MinIO raw -> Spark curated -> ClickHouse -> optimize.
Schedule: 02:00 UTC (05:00 EAT) every day.
"""

import logging
from datetime import datetime, timedelta

import boto3
import requests
from airflow import DAG
from airflow.decorators import task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# S3A / MinIO settings reused by both SparkSubmitOperators
# ---------------------------------------------------------------------------
S3A_CONF = {
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.access.key": "minioadmin",
    "spark.hadoop.fs.s3a.secret.key": "minioadmin",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
}

CLICKHOUSE_URL = "http://clickhouse:8123/"
CLICKHOUSE_DB = "powerconnect"

# ---------------------------------------------------------------------------
# Default args
# ---------------------------------------------------------------------------
default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2025, 1, 1),
}

# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="powerconnect_batch_pipeline",
    default_args=default_args,
    schedule_interval="0 2 * * *",
    catchup=False,
    description="Daily: MinIO raw -> Spark curated -> ClickHouse -> optimize",
    tags=["powerconnect", "batch"],
) as dag:

    # -----------------------------------------------------------------------
    # Task 1: check that yesterday's raw partition exists in MinIO
    # -----------------------------------------------------------------------
    @task(task_id="check_raw_data")
    def check_raw_data(ds: str) -> str:
        """
        Verify that s3a://pc-raw/year=YYYY/month=MM/day=DD/ partition
        exists and is non-empty.  ds is the logical date (Airflow {{ ds }}).
        """
        target = datetime.strptime(ds, "%Y-%m-%d").date()
        prefix = (
            f"year={target.year}/"
            f"month={target.month:02d}/"
            f"day={target.day:02d}/"
        )

        s3 = boto3.client(
            "s3",
            endpoint_url="http://minio:9000",
            aws_access_key_id="minioadmin",
            aws_secret_access_key="minioadmin",
        )

        response = s3.list_objects_v2(
            Bucket="pc-raw",
            Prefix=prefix,
            MaxKeys=1,
        )

        count = response.get("KeyCount", 0)
        if count == 0:
            raise FileNotFoundError(
                f"No raw data found in s3a://pc-raw/{prefix} for date {ds}. "
                "Pipeline aborted."
            )

        log.info("Raw partition s3a://pc-raw/%s exists (%d object(s) found).", prefix, count)
        return prefix

    # -----------------------------------------------------------------------
    # Task 2: Spark — raw Parquet -> curated Parquet
    # -----------------------------------------------------------------------
    spark_raw_to_curated = SparkSubmitOperator(
        task_id="spark_raw_to_curated",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/raw_to_curated.py",
        application_args=["--date", "{{ ds }}"],
        conf=S3A_CONF,
        name="raw_to_curated_{{ ds }}",
        verbose=False,
    )

    # -----------------------------------------------------------------------
    # Task 3: Spark — curated Parquet -> ClickHouse
    # -----------------------------------------------------------------------
    spark_curated_to_clickhouse = SparkSubmitOperator(
        task_id="spark_curated_to_clickhouse",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/curated_to_clickhouse.py",
        application_args=["--date", "{{ ds }}"],
        conf=S3A_CONF,
        depends_on_past=False,
        name="curated_to_clickhouse_{{ ds }}",
        verbose=False,
    )

    # -----------------------------------------------------------------------
    # Task 4: OPTIMIZE TABLE in ClickHouse
    # -----------------------------------------------------------------------
    @task(task_id="optimize_clickhouse")
    def optimize_clickhouse() -> None:
        """Send OPTIMIZE TABLE ... FINAL to ClickHouse via HTTP API."""
        sql = "OPTIMIZE TABLE powerconnect.fact_meter_readings FINAL"
        log.info("Running: %s", sql)
        response = requests.post(
            CLICKHOUSE_URL,
            data=sql.encode("utf-8"),
            params={"database": CLICKHOUSE_DB},
            timeout=120,
        )
        response.raise_for_status()
        log.info("OPTIMIZE completed. ClickHouse response: %s", response.text.strip())

    # -----------------------------------------------------------------------
    # Task 5: log row count from ClickHouse
    # -----------------------------------------------------------------------
    @task(task_id="log_pipeline_stats")
    def log_pipeline_stats(ds: str) -> None:
        """Query ClickHouse for the row count written for today's run date."""
        sql = (
            f"SELECT count() FROM powerconnect.fact_meter_readings "
            f"WHERE toDate(device_timestamp) = toDate('{ds}')"
        )
        response = requests.post(
            CLICKHOUSE_URL,
            data=(sql + " FORMAT TabSeparated").encode("utf-8"),
            params={"database": CLICKHOUSE_DB},
            timeout=30,
        )
        response.raise_for_status()
        row_count = response.text.strip()
        log.info(
            "[batch_pipeline] date=%s  fact_meter_readings rows=%s",
            ds,
            row_count,
        )

    # -----------------------------------------------------------------------
    # Wire up dependencies
    # -----------------------------------------------------------------------
    check = check_raw_data()
    opt = optimize_clickhouse()
    stats = log_pipeline_stats()

    check >> spark_raw_to_curated >> spark_curated_to_clickhouse >> opt >> stats
