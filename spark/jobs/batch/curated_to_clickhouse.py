"""
curated_to_clickhouse.py
Batch job: reads one day of curated Parquet from MinIO (s3a://pc-curated/)
and upserts into ClickHouse table powerconnect.fact_meter_readings.

Partition safety: the target month's partition is dropped via a direct JDBC
call BEFORE writing, so only that month's data is replaced — not the whole
table.  The ClickHouse table must be partitioned by toYYYYMM(device_timestamp),
which matches the DDL in clickhouse/schemas/.

Run:
    spark-submit \
        --packages com.clickhouse:clickhouse-jdbc:0.6.0 \
        spark/jobs/batch/curated_to_clickhouse.py --date 2025-06-13

S3A credentials are expected via spark-defaults.conf (see spark/conf/).
ClickHouse credentials are read from environment variables.
"""

import argparse
import os
from datetime import date, timedelta

from pyspark.sql import SparkSession

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(description="Curated → ClickHouse batch job")
    parser.add_argument(
        "--date",
        default=str(date.today() - timedelta(days=1)),
        help="Processing date in YYYY-MM-DD format (default: yesterday)",
    )
    return parser.parse_args()

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = os.environ.get("CLICKHOUSE_PORT", "8123")
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASS = os.environ.get("CLICKHOUSE_PASSWORD", "")

CLICKHOUSE_DB    = "powerconnect"
CLICKHOUSE_TABLE = f"{CLICKHOUSE_DB}.fact_meter_readings"
CLICKHOUSE_URL   = (
    f"jdbc:clickhouse://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}/{CLICKHOUSE_DB}"
)
CLICKHOUSE_DRIVER = "com.clickhouse.jdbc.ClickHouseDriver"

CURATED_BASE = "s3a://pc-curated"

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    args = parse_args()
    target_date = date.fromisoformat(args.date)

    year_str  = str(target_date.year)
    month_str = f"{target_date.month:02d}"
    day_str   = f"{target_date.day:02d}"

    # Integer YYYYMM value used by toYYYYMM() in ClickHouse
    yyyymm = int(f"{year_str}{month_str}")

    input_path = f"{CURATED_BASE}/year={year_str}/month={month_str}/day={day_str}/"

    spark = (
        SparkSession.builder
        .appName(f"curated_to_clickhouse_{args.date}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # -----------------------------------------------------------------------
    # Read curated Parquet
    # -----------------------------------------------------------------------
    curated_df = spark.read.parquet(input_path)
    row_count  = curated_df.count()
    print(f"[curated_to_clickhouse] date={args.date}  rows_read={row_count}")

    # -----------------------------------------------------------------------
    # Drop the target month's partition in ClickHouse before writing.
    # This avoids a full-table truncate while still making the load idempotent.
    # Uses the JVM gateway so no extra Python ClickHouse client is required.
    # -----------------------------------------------------------------------
    jvm = spark.sparkContext._jvm

    # Register the ClickHouse driver if not already present on the JVM classpath
    jvm.Class.forName(CLICKHOUSE_DRIVER)

    jdbc_props = jvm.java.util.Properties()
    jdbc_props.setProperty("user",     CLICKHOUSE_USER)
    jdbc_props.setProperty("password", CLICKHOUSE_PASS)

    conn = jvm.java.sql.DriverManager.getConnection(CLICKHOUSE_URL, jdbc_props)
    try:
        stmt = conn.createStatement()
        # ALTER TABLE … DROP PARTITION targets the toYYYYMM partition granule
        drop_sql = (
            f"ALTER TABLE {CLICKHOUSE_TABLE} DROP PARTITION {yyyymm}"
        )
        print(f"[curated_to_clickhouse] Dropping partition: {drop_sql}")
        stmt.execute(drop_sql)
        stmt.close()
    finally:
        conn.close()

    # -----------------------------------------------------------------------
    # Write to ClickHouse via JDBC in append mode
    # (partition was just dropped, so this is effectively an overwrite of that
    # month's slice without touching any other month)
    # -----------------------------------------------------------------------
    jdbc_write_props = {
        "driver":   CLICKHOUSE_DRIVER,
        "user":     CLICKHOUSE_USER,
        "password": CLICKHOUSE_PASS,
        # ClickHouse JDBC batch size hint
        "batchsize": "10000",
    }

    (
        curated_df.write
        .mode("append")
        .format("jdbc")
        .option("url",    CLICKHOUSE_URL)
        .option("dbtable", CLICKHOUSE_TABLE)
        .options(**jdbc_write_props)
        .save()
    )

    print(f"[curated_to_clickhouse] date={args.date}  rows_written={row_count}")

    spark.stop()


if __name__ == "__main__":
    main()
