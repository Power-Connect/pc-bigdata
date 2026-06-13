"""
dag_ml_refresh.py
Weekly ML model refresh: anomaly scoring + customer segmentation.
Schedule: Monday 04:00 UTC.
"""

import logging
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.decorators import task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

log = logging.getLogger(__name__)

CLICKHOUSE_URL = "http://clickhouse:8123/"
CLICKHOUSE_DB = "powerconnect"

S3A_CONF = {
    "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
    "spark.hadoop.fs.s3a.access.key": "minioadmin",
    "spark.hadoop.fs.s3a.secret.key": "minioadmin",
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
}

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2025, 1, 1),
}


def _ch_query(sql: str) -> list[list[str]]:
    """Execute a ClickHouse SELECT; return rows as list-of-list-of-strings."""
    formatted = sql.rstrip().rstrip(";") + " FORMAT TabSeparated"
    response = requests.post(
        CLICKHOUSE_URL,
        data=formatted.encode("utf-8"),
        params={"database": CLICKHOUSE_DB},
        timeout=60,
    )
    response.raise_for_status()
    raw = response.text.strip()
    if not raw:
        return []
    return [line.split("\t") for line in raw.splitlines() if line]


with DAG(
    dag_id="powerconnect_ml_refresh",
    default_args=default_args,
    schedule_interval="0 4 * * 1",
    catchup=False,
    description="Weekly ML refresh: anomaly scoring and customer segmentation",
    tags=["powerconnect", "ml"],
) as dag:

    # -----------------------------------------------------------------------
    # Task 1: refresh anomaly scores (IsolationForest-equivalent rule-based)
    #
    # The PySpark script reads the last 30 days from ClickHouse, applies
    # rule-based anomaly scoring, and writes results back to
    # fact_anomaly_scores.
    # -----------------------------------------------------------------------
    refresh_anomaly_scores = SparkSubmitOperator(
        task_id="refresh_anomaly_scores",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ml_anomaly_scoring.py",
        application_args=["--lookback-days", "30"],
        conf={
            **S3A_CONF,
            # Ensure enough memory for model computation
            "spark.executor.memory": "2g",
            "spark.driver.memory": "2g",
        },
        name="ml_anomaly_scoring_{{ ds }}",
        verbose=False,
    )

    # -----------------------------------------------------------------------
    # Task 2: refresh customer segments (KMeans k=4)
    #
    # The PySpark script reads consumption features from ClickHouse,
    # runs KMeans clustering with k=4, and writes results to
    # dim_customer_segments.
    # -----------------------------------------------------------------------
    refresh_customer_segments = SparkSubmitOperator(
        task_id="refresh_customer_segments",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/ml_customer_segmentation.py",
        application_args=["--k", "4", "--lookback-days", "30"],
        conf={
            **S3A_CONF,
            "spark.executor.memory": "2g",
            "spark.driver.memory": "2g",
        },
        name="ml_customer_segmentation_{{ ds }}",
        verbose=False,
    )

    # -----------------------------------------------------------------------
    # Task 3: log how many anomaly scores and segments were updated
    # -----------------------------------------------------------------------
    @task(task_id="log_ml_refresh_stats")
    def log_ml_refresh_stats(ds: str) -> None:
        """
        Query ClickHouse for updated anomaly score and segment counts and
        log the results.
        """
        # Count anomaly scores refreshed in the current run window
        anomaly_rows = _ch_query(
            """
            SELECT count()
            FROM powerconnect.fact_anomaly_scores
            WHERE toDate(scored_at) = today()
            """
        )
        anomaly_count = int(anomaly_rows[0][0]) if anomaly_rows else 0

        # Count distinct segments populated in dim_customer_segments
        segment_rows = _ch_query(
            """
            SELECT count()
            FROM powerconnect.dim_customer_segments
            WHERE toDate(updated_at) = today()
            """
        )
        segment_count = int(segment_rows[0][0]) if segment_rows else 0

        log.info(
            "[ml_refresh] run_date=%s  anomaly_scores_updated=%d  customer_segments_updated=%d",
            ds,
            anomaly_count,
            segment_count,
        )

    # -----------------------------------------------------------------------
    # Wire up: anomaly and segmentation can run in parallel; log stats after
    # -----------------------------------------------------------------------
    stats = log_ml_refresh_stats()

    [refresh_anomaly_scores, refresh_customer_segments] >> stats
