"""
kafka_to_minio_raw.py
Structured Streaming job: reads meter readings from Kafka,
parses JSON, and writes partitioned Parquet to MinIO (s3a://pc-raw/).
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, year, month, dayofmonth
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, FloatType,
    IntegerType, BooleanType, TimestampType
)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
KAFKA_SERVERS = os.environ.get("SPARK_KAFKA_SERVERS", "kafka:29092")
KAFKA_TOPIC   = "meter.readings.raw"
OUTPUT_PATH   = "s3a://pc-raw/"
CHECKPOINT    = "s3a://pc-raw/_checkpoints/kafka_to_raw/"
TRIGGER_INTERVAL = "60 seconds"

# ---------------------------------------------------------------------------
# Schema — mirrors every field produced by the ESP32 / Kafka producer
# ---------------------------------------------------------------------------
METER_SCHEMA = StructType([
    StructField("meter_id",         StringType(),  True),
    StructField("device_timestamp", StringType(),  True),   # ISO-8601 string
    StructField("ingested_at",      StringType(),  True),   # ISO-8601 string
    StructField("voltage",          DoubleType(),  True),
    StructField("current_a",        DoubleType(),  True),
    StructField("power_w",          DoubleType(),  True),
    StructField("energy_kwh",       DoubleType(),  True),
    StructField("remaining_units",  DoubleType(),  True),
    StructField("power_factor",     FloatType(),   True),
    StructField("frequency",        FloatType(),   True),
    StructField("temperature",      FloatType(),   True),
    StructField("signal_strength",  IntegerType(), True),
    StructField("battery_level",    FloatType(),   True),
    StructField("power_status",     BooleanType(), True),
    StructField("region",           StringType(),  True),
    StructField("residence_type",   StringType(),  True),
    StructField("latitude",         DoubleType(),  True),
    StructField("longitude",        DoubleType(),  True),
    StructField("anomaly_label",    StringType(),  True),
    StructField("source",           StringType(),  True),
])

# ---------------------------------------------------------------------------
# SparkSession
# ---------------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("kafka_to_minio_raw")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# Read from Kafka
# ---------------------------------------------------------------------------
raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

# ---------------------------------------------------------------------------
# Parse JSON payload
# ---------------------------------------------------------------------------
parsed = (
    raw_stream
    .selectExpr("CAST(value AS STRING) AS json_str")
    .select(from_json(col("json_str"), METER_SCHEMA).alias("data"))
    .select("data.*")
)

# ---------------------------------------------------------------------------
# Add partition columns derived from device_timestamp
# ---------------------------------------------------------------------------
enriched = (
    parsed
    .withColumn("_ts", to_timestamp(col("device_timestamp")))
    .withColumn("year",  year(col("_ts")).cast(StringType()))
    .withColumn("month", month(col("_ts")).cast(StringType()))
    .withColumn("day",   dayofmonth(col("_ts")).cast(StringType()))
    .drop("_ts")
)

# ---------------------------------------------------------------------------
# Write to MinIO in Parquet, partitioned by year / month / day
# ---------------------------------------------------------------------------
query = (
    enriched.writeStream
    .format("parquet")
    .option("path", OUTPUT_PATH)
    .option("checkpointLocation", CHECKPOINT)
    .partitionBy("year", "month", "day")
    .trigger(processingTime=TRIGGER_INTERVAL)
    .start()
)

query.awaitTermination()
