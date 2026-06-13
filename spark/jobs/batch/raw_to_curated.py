"""
raw_to_curated.py
Batch job: reads one day of raw Parquet from MinIO (s3a://pc-raw/),
enriches with PostgreSQL meters metadata, adds quality flags, and
writes curated Parquet to s3a://pc-curated/.

Run:
    spark-submit \
        --packages org.postgresql:postgresql:42.7.3 \
        spark/jobs/batch/raw_to_curated.py --date 2025-06-13

S3A credentials are expected via spark-defaults.conf (see spark/conf/).
JDBC credentials are read from environment variables.
"""

import argparse
import os
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, when, lit

# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(description="Raw → Curated batch job")
    parser.add_argument(
        "--date",
        default=str(date.today() - timedelta(days=1)),
        help="Processing date in YYYY-MM-DD format (default: yesterday)",
    )
    return parser.parse_args()

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

POSTGRES_URL  = os.environ.get("POSTGRES_URL",      "jdbc:postgresql://host.docker.internal:5432/smartmeter")
POSTGRES_USER = os.environ.get("POSTGRES_USER",     "postgres")
POSTGRES_PASS = os.environ.get("POSTGRES_PASSWORD", "postgres")

RAW_BASE     = "s3a://pc-raw"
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

    input_path  = f"{RAW_BASE}/year={year_str}/month={month_str}/day={day_str}/"
    output_path = f"{CURATED_BASE}/year={year_str}/month={month_str}/day={day_str}/"

    spark = (
        SparkSession.builder
        .appName(f"raw_to_curated_{args.date}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # -----------------------------------------------------------------------
    # Read raw Parquet
    # -----------------------------------------------------------------------
    raw_df = spark.read.parquet(input_path)

    # -----------------------------------------------------------------------
    # Load meters dimension from PostgreSQL
    # Columns of interest: meter_number, region, residence_type, connection_type
    # -----------------------------------------------------------------------
    meters_df = (
        spark.read
        .format("jdbc")
        .option("url",      POSTGRES_URL)
        .option("dbtable",  "meters")
        .option("user",     POSTGRES_USER)
        .option("password", POSTGRES_PASS)
        .option("driver",   "org.postgresql.Driver")
        .load()
        .select(
            col("meter_number"),
            col("region").alias("db_region"),
            col("residence_type").alias("db_residence_type"),
            col("connection_type").alias("db_connection_type"),
        )
    )

    # -----------------------------------------------------------------------
    # Join: LEFT join so every raw row is preserved even without a DB match.
    # coalesce keeps the DB value where it exists, falls back to the generator
    # value embedded in the raw record.
    # -----------------------------------------------------------------------
    joined_df = raw_df.join(
        meters_df,
        on=raw_df["meter_id"] == meters_df["meter_number"],
        how="left",
    )

    enriched_df = (
        joined_df
        .withColumn("region",           coalesce(col("db_region"),           col("region")))
        .withColumn("residence_type",   coalesce(col("db_residence_type"),   col("residence_type")))
        .withColumn("connection_type",  coalesce(col("db_connection_type"),  col("connection_type")))
        # Drop the redundant DB columns and the join key we added
        .drop("meter_number", "db_region", "db_residence_type", "db_connection_type")
    )

    # -----------------------------------------------------------------------
    # Quality flag: 1 if voltage out of [0, 300] or energy_kwh negative
    # -----------------------------------------------------------------------
    flagged_df = enriched_df.withColumn(
        "quality_flag",
        when(
            (col("voltage") < 0)
            | (col("voltage") > 300)
            | (col("energy_kwh") < 0),
            lit(1),
        ).otherwise(lit(0)),
    )

    # -----------------------------------------------------------------------
    # Anomaly candidate: theft pattern — high voltage, near-zero power and energy
    # -----------------------------------------------------------------------
    curated_df = flagged_df.withColumn(
        "is_anomaly_cand",
        when(
            (col("voltage") > 180)
            & (col("power_w") < 1.0)
            & (col("energy_kwh") < 0.001),
            lit(1),
        ).otherwise(lit(0)),
    )

    # -----------------------------------------------------------------------
    # Write curated Parquet (overwrite this day's partition only)
    # -----------------------------------------------------------------------
    (
        curated_df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    row_count = spark.read.parquet(output_path).count()
    print(f"[raw_to_curated] date={args.date}  rows_written={row_count}")

    spark.stop()


if __name__ == "__main__":
    main()
