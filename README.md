# PowerConnect Big Data Analytics

Reference big data analytics pipeline for TANESCO smart meter data. Demonstrates the full data engineering stack — from ESP32 edge devices through Kafka streaming, Spark processing, and MinIO object storage to ClickHouse OLAP and interactive dashboards. Built as a portfolio showcase of production-grade data engineering practices.

---

## Architecture Diagram

```
ESP32 Meters ──MQTT──► Spring Boot ──► Kafka (meter.readings.raw)
                            │                       │
                       MQTT Bridge          Spark Structured
                    (mqtt_kafka_bridge)       Streaming job
                                          (kafka_to_minio_raw.py)
                                                    │
                                           MinIO  s3a://pc-raw/
                                           (partitioned Parquet)
                                                    │
                                        Spark Batch (Airflow DAG)
                                         (raw_to_curated.py)
                                                    │
                                          MinIO  s3a://pc-curated/
                                          (cleaned, enriched Parquet)
                                                    │
                                        Spark Batch (Airflow DAG)
                                        (curated_to_clickhouse.py)
                                                    │
                                          ClickHouse OLAP
                                         (AggregatingMergeTree MVs)
                                           ↙               ↘
                                    JupyterLab          Superset
                                  (analysis notebooks)  (dashboards)
```

---

## Tech Stack

| Tool | Version | Role | Port |
|---|---|---|---|
| Apache Kafka | 7.6.1 (Confluent) | Message broker — meter reading stream | 9092 |
| Apache ZooKeeper | 7.6.1 (Confluent) | Kafka coordination | 2181 |
| Kafka Connect | 7.6.1 (Confluent) | Debezium CDC connector host | 8083 |
| Apache Spark | 3.5.1 | Structured Streaming + batch ETL | 8181 (master UI), 7077 |
| MinIO | RELEASE.2024-05-01 | S3-compatible object store (raw + curated + models) | 9000 (API), 9001 (console) |
| ClickHouse | 24.3 | OLAP columnar database with Materialized Views | 8123 (HTTP), 9100 (native) |
| JupyterLab | pyspark-notebook:spark-3.5.1 | Interactive analysis notebooks | 8888 |
| Apache Superset | 3.1.1 | BI dashboards | 8088 |
| Apache Airflow | 2.9.1 | Batch pipeline orchestration (CeleryExecutor) | 8089 |
| Redis | 7 | Airflow Celery broker | 6380 |
| PostgreSQL | 15 | Airflow metadata database | 5433 |

---

## Quick Start

### 1. Prerequisites

- Docker Desktop with at least **8 GB RAM** allocated (Settings > Resources)
- Docker Compose v2 (`docker compose` command, not `docker-compose`)
- Free ports: 2181, 6380, 7077, 8083, 8088, 8089, 8123, 8181, 8182, 8888, 9000, 9001, 9092, 9100

### 2. Clone and enter the module

```bash
git clone https://github.com/jumarubea/PowerConnect.git
cd PowerConnect/v2/pc-bigdata
```

### 3. Configure environment

```bash
cp .env.example .env
# Edit .env if you need to override any defaults (MinIO credentials, Kafka bootstrap, etc.)
```

### 4. Start all services

```bash
docker compose up -d
```

Wait ~60 seconds for all containers to reach healthy state. Check status:

```bash
docker compose ps
```

MinIO bucket initialisation (`minio-init`) runs automatically and creates three buckets: `pc-raw`, `pc-curated`, and `pc-models`.

### 5. Seed sample data

Generate synthetic meter readings and publish them directly to Kafka:

```bash
docker compose run --rm data-generator
```

This produces JSON payloads covering multiple meters across Tanzanian regions with realistic voltage, power, and energy profiles, including a small percentage of anomaly-labelled records.

### 6. Start the Spark Structured Streaming job

Submit the Kafka-to-MinIO streaming job against the containerised Spark cluster:

```bash
docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,\
org.apache.hadoop:hadoop-aws:3.3.4,\
com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark/jobs/streaming/kafka_to_minio_raw.py
```

The job reads from the `meter.readings.raw` topic and writes partitioned Parquet to `s3a://pc-raw/` with a 60-second micro-batch trigger.

### 7. Access the UIs

| Service | URL | Default credentials |
|---|---|---|
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| ClickHouse HTTP | http://localhost:8123/play | (no auth) |
| JupyterLab | http://localhost:8888 | (no token by default) |
| Superset | http://localhost:8088 | admin / admin |
| Airflow | http://localhost:8089 | admin / admin |
| Spark Master UI | http://localhost:8181 | — |

---

## Enabling Kafka in the Spring Boot Backend

The `pc-backend` service publishes meter readings to Kafka only when explicitly enabled. To connect the live backend to this pipeline:

1. Open `pc-backend/.env` (or `pc-backend/src/main/resources/application.properties`).
2. Set:
   ```
   KAFKA_ENABLED=true
   KAFKA_BOOTSTRAP_SERVERS=localhost:9092
   ```
3. Restart the backend service.

The backend will then produce to the `meter.readings.raw` topic that the Spark streaming job consumes. Ensure the `pc-bigdata` stack is running first so the broker is reachable.

---

## Pipeline Stages

### Source — ESP32 Smart Meters
ESP32 devices fitted with a SIM800L GSM module publish JSON meter readings over MQTT every ~5 minutes. Fields include voltage, current, power (W), energy (kWh), remaining prepaid units, power factor, frequency, temperature, GPS coordinates, and signal strength.

### Ingestion — MQTT Bridge + Kafka
The `mqtt_kafka_bridge` producer service subscribes to the MQTT broker and forwards each message into the `meter.readings.raw` Kafka topic. The Spring Boot backend can also publish directly when `KAFKA_ENABLED=true`. Kafka Connect with a Debezium PostgreSQL connector is available for CDC capture of transactional database changes.

### Processing — Spark Structured Streaming
`kafka_to_minio_raw.py` consumes the raw Kafka topic, parses the JSON payload against a typed schema, adds `year/month/day` partition columns derived from `device_timestamp`, and writes Parquet files to `s3a://pc-raw/` every 60 seconds with exactly-once checkpointing.

### Batch ETL — Spark + Airflow
Airflow DAGs (`dag_batch_pipeline.py`) schedule the two Spark batch jobs:
- `raw_to_curated.py` — deduplicates, casts types, applies data-quality flags (`quality_flag`), and writes to `s3a://pc-curated/`.
- `curated_to_clickhouse.py` — loads curated Parquet into `powerconnect.fact_meter_readings` and refreshes dimension tables.

A separate `dag_ml_refresh.py` re-trains the anomaly models on a nightly schedule. `dag_data_quality.py` runs row-count and null-rate checks after each batch load.

### Storage — MinIO (Data Lake) + ClickHouse (OLAP)
MinIO stores three tiers: `pc-raw` (immutable landing zone), `pc-curated` (cleansed Parquet), and `pc-models` (serialised ML artefacts). ClickHouse holds the analytical schema — `fact_meter_readings`, `dim_meters`, `dim_customer_segments`, `fact_anomaly_scores` — plus AggregatingMergeTree Materialized Views for sub-second aggregation queries.

### Analytics — JupyterLab + Superset
Six notebooks (see below) query ClickHouse directly via `clickhouse-driver`. Superset connects to ClickHouse over the HTTP interface and serves operational dashboards for TANESCO control-room staff.

---

## Insights Generated

- **EDA and Data Quality** (`00_EDA_and_Data_Quality.ipynb`) — Distribution analysis of voltage, power, and energy across regions; null-rate and outlier profiling; per-region data completeness heatmap.
- **Anomaly and Non-Technical Loss Detection** (`01_Anomaly_and_Theft_Detection.ipynb`) — IsolationForest scoring combined with a deterministic bypass fingerprint rule (voltage present + near-zero energy for 3+ consecutive readings) to identify likely electricity theft; results written to `fact_anomaly_scores`.
- **Load Forecasting** (`02_Load_Forecasting.ipynb`) — Time-series demand forecasting per region using historical consumption trends to support generation scheduling and load-shedding decisions.
- **Customer Segmentation** (`03_Customer_Segmentation.ipynb`) — K-means clustering of meters by consumption patterns, peak-hour behaviour, and residence type to produce actionable customer segments in `dim_customer_segments`.
- **Peak Demand Analysis** (`04_Peak_Demand_Analysis.ipynb`) — Hourly and daily peak demand characterisation by region and residence type; identification of stress periods on distribution infrastructure.
- **Revenue Analytics** (`05_Revenue_Analytics.ipynb`) — Prepaid unit depletion rates, revenue-at-risk from flagged anomaly meters, and region-level billing reconciliation.

---

## Known Setup Notes

**Kafka dual-listener requirement**
Kafka advertises two listeners: `PLAINTEXT://kafka:29092` for inter-container traffic (Spark, Connect, the MQTT bridge) and `PLAINTEXT_HOST://localhost:9092` for host-machine clients (the Spring Boot backend, `kafka-console-consumer`). If you see `LEADER_NOT_AVAILABLE` errors from a host-side client, confirm `KAFKA_ADVERTISED_LISTENERS` in `docker-compose.yml` matches your host's reachable address.

**S3A jar download on first Spark submit**
The `--packages` flag on the first `spark-submit` pulls `hadoop-aws` and `aws-java-sdk-bundle` from Maven Central into the Spark container's local Ivy cache. This can take approximately 2 minutes on a typical broadband connection. Subsequent submits use the cached jars and start immediately.

**Debezium requires `wal_level=logical` on PostgreSQL**
If you register the Debezium PostgreSQL connector (`kafka/debezium_postgres_connector.json`) against the `pc-backend` Postgres instance, that database must have `wal_level = logical` set in `postgresql.conf` and the replication slot user must have the `REPLICATION` privilege. The Airflow metadata Postgres bundled here does not need CDC and is not affected.

**ClickHouse Materialized View backfill after initial load**
The `mv_daily_consumption` Materialized View only captures rows inserted after it is created. After the first `curated_to_clickhouse.py` batch run populates `fact_meter_readings`, backfill the MV manually:

```sql
INSERT INTO powerconnect.mv_daily_consumption_data
SELECT
    meter_id,
    toDate(device_timestamp)             AS reading_date,
    region,
    residence_type,
    sumState(energy_kwh)                 AS total_consumption,
    maxState(power_w)                    AS peak_power,
    avgState(power_w)                    AS avg_power,
    minState(power_w)                    AS min_power,
    countState()                         AS reading_count,
    avgState(voltage)                    AS avg_voltage,
    avgState(power_factor)               AS avg_power_factor,
    sumState(toUInt8(quality_flag = 0))  AS clean_readings
FROM powerconnect.fact_meter_readings
GROUP BY meter_id, toDate(device_timestamp), region, residence_type;
```

Run this once via the ClickHouse HTTP playground at `http://localhost:8123/play` or with `clickhouse-client`.
